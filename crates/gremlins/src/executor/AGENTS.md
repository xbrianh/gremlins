# executor/ — the gremlin runtime layer

The executor is the harness that turns a loaded definition tree into a
running gremlin. It owns the gremlin handle (`Gremlin`), the persisted
`state.json` + artifact registry (`StateStore`), the stage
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

`gremlin` and `state` are the only children of private `ownership`, a visibility
boundary with no logic or state. Their public paths remain `executor::gremlin`
and `executor::state`, including `state::contracts`. Every other executor module
stays outside that boundary. State owns physical construction, observations,
resolver selection and consuming handoff; Gremlin owns logical run selection and
retains backing authority. Backend creation, writable/editable resolution and
confirmed-opening capture are confined to this subtree, including fixture
extractors. Catalogue and summary observations remain read-only.

Executor callers use named claimed operations such as `Gremlin::open_claimed`,
`Gremlin::put_claimed_artifact` and `Gremlin::remove_claimed`, not raw backend acquisition.
The registry still issues the unique inactive claim; visibility alone is neither
a reservation nor a claim. Views and projection consumers need no new claims.

## File map

| File | Role |
|---|---|
| `mod.rs` | Module declarations and `RunError` — the coarse failure vocabulary the run loop returns. |
| `gremlin.rs` | Writable `Gremlin` worker, read-only `DirectRunResult`, non-cloneable `TerminalOwner`, and opaque terminal `ChildResult`. Scratchpad location, creation, clearing, and deletion. Identity validation (`GremlinId`), environment assembly (`resolve_env`/`system_env`), and the `init`/`init_chat`/`open_claimed`/`fork_with_context` constructors. Also `GremlinConfig` (ephemeral vs persistent backing), runtime configuration, and private checkpoint scalar interpretation. Deferred runtime operations live in `gremlin/runtime.rs`. |
| `gremlin/invocations.rs` | Private checked active-invocation edits, opaque non-cloneable registrations, consuming retirement and named stale resets on exact worker/terminal backing. |
| `gremlin/launch.rs` | Shared standalone/daemon pipeline validation, candidate generation, exclusive creation and worker assembly; opaque paired pipeline preparation and options readiness; `Gremlin::init_chat` consumes a chat-specific claimed attempt and returns an opaque prepared chat without a worktree or serialized definition. Both own initial state and progress. |
| `gremlin/runtime.rs` | `prepare_run`, deferred resume position, definition/environment loading and runtime installation; worker-owned bootstrap eligibility and skip guards. |
| `gremlin/primitives.rs` | Worker-owned model/client selection and agent/exec checkout preparation on the exact retained backing. |
| `gremlin/conversations.rs` | Worker-owned chat/pipeline conversation scope, fresh-slot reset, restore, delta/replacement persistence and cancellation policy. |
| `gremlin/bootstrap_outputs.rs` | Private bootstrap output checkout preparation, substitution aliases, regular-file validation and import on the worker's backing. |
| `gremlin/resume.rs` | `ResumeModelInput`, `Gremlin::recover_resume_claimed`, `Gremlin::prepare_resume_claimed` and `Gremlin::apply_selection_claimed`: consuming claimed recovery, resume planning, claimed child selection publication, ordinary resume publication, and protected successor publication. |
| `gremlin/fork.rs` | Claimed child construction deriving destination identity from registry authority, model/client selection, inherited state and missing-field defaults, and definition snapshot. |
| `gremlin/workspace.rs` | Workspace copying, fork and clean commands, and workspace removal. |
| `gremlin/stage_errors.rs` | Private Gremlin-owned stage-error selection, first-writer record policy, best-effort current status, strict explicit-suffix resume reads, and authorized bail retirement over physical storage primitives. |
| `gremlin/projection.rs` | Pure private cursor interpretation from borrowed checkpoint objects: display-copy projection, root-stage and optional model-path facts. Never reads storage or writes checkpoints. |
| `gremlin/progress.rs` | Private frame/path builders, compact history entries, occurrence admission, cursor transition, ordered output selection and checkpoint candidate updates in combined publication planning, checked worker publication and exact-path completion predicate. |
| `state.rs` | Storage creation, physical observation and consuming handoff boundary. State resolves scoped test registrations once and otherwise supplies opaque family/catalogue observations; private Gremlin discovery owns shared ordinary and protected identity and winner selection. Effective binding selection and the output checkpoint key belong to Gremlin, which privately retains the selected backing. |
| `protected_publication` | Opaque protected-publication envelopes, family observations and single-use storage placements. Only a private Gremlin child unpacks envelopes and applies Gremlin's shared identity/winner rule before consuming a placement. |
| `gremlin/history.rs` | Private progress entry encoding, boundary interpretation, checked planning, best-effort observer reconstruction and occurrence folding. Ordinary reads release their read-only observation before folding; protected rewind retains its separate namespace through publication. |
| `state/` | Storage behind `state.rs`: `contracts` (the `StateStore` trait and its types), `backend` (registration resolution, physical observation composition and exact handoff), `filesystem` (`FileSystemStateStore`), private `contracts/writers` (shared blocking-job registration, lease admission and drain), `durable` (locking and atomic writes), `artifacts` (registry I/O), private `history` (opaque reserved stream slot/name mapping), private `staging` (payload preparation, locked physical reads, append and checkpoint installation with cleanup and retention). Provides exact-version conditional checkpoint replacement with bounded opaque companions, ordered durability, post-lock lease admission and registered writer drain. |
| `gremlin/artifact_reads.rs` | Private retained-backing reader, effective selection and shared output merge; implements narrow `ArtifactRead` without write authority. |
| `checkout.rs` | Executor-private, non-`StateStore` artifact workspace. Owns temporary files, key admission, private slots and actual local bindings; implements `ArtifactRead`. |
| `run_log.rs` | Cloneable `RunLog`: lazy, batching single owner of the run log append stream for nonusage bus display events and acknowledged durable accounting bytes. |
| `accounting.rs` | `AccountingError` owns native request conflicts, diagnostics, direct JSON errors and retained storage causes. `AccountingCollector`: lossless usage collection, collector-owned lazy journal cache, durable log appends, projections, checkpoint barriers, and sticky accounting failures. |
| `accounting/` | `journal` owns checkpoint format and inclusion, validation, deduplication, replay, complete state encoding, RunUsage and guarded conflict retries over generic storage; `projection` owns counter and correlation-path folding rules; `ledger` provides immutable validated usage queries. |
| `run.rs` | The sequential stage loop. `Gremlin::run` walks `next_stage()` in declaration order, drives each through `run_stage_scoped`, and owns announcement, dispatch and `loop_iter` bookkeeping. Gremlin owns stage attempt setup and bail retirement. `run_stage` dispatches by `ExecutorStage` variant. |
| `parallel.rs` | Parallel fan-out/fan-in. Forks one child gremlin per child stage, launches via supervisor, awaits `LaunchResult::wait`, applies `ErrorPolicy`, publishes child outputs through the parent, and consumes terminal results for workspace cleanup. |
| `supervisor/` | Single-instance daemon, split into sub-modules since the `break-executor` refactor. `mod.rs` owns the accept loop and op dispatch; `run_registry.rs` owns `RunHandle`/`RunState` and the live run registry. See `supervisor/AGENTS.md` for the full sub-module map. |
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

`gremlin::ChatPrefetchReader` captures the configured disk root once, with the
existing provisioning and original path spelling. Each whole-ID query scans
that scope anew through state's shared physical family predicate; it does not
resolve registrations, acquire a store, recover, lock or write. Gremlin's shared
winner requires an exact raw string ID before comparing full directory keys.

There are two checkpoint observations: best-effort objects establish the winner,
then only that location is reread directly as UTF-8 JSON. A failed second read
has no fallback; a valid nonobject simply supplies no fields. The detached
`ChatAttemptSummary` exposes only optional literal string facts. Only a nonempty
string `attempt` from the second observation selects a diagnostic suffix,
verbatim, via state's private name mapping at that same location. Numeric
attempts never select a diagnostic. Missing or invalid diagnostic detail omits
only that fact; empty strings remain present. Ordinary status and resume
selection are separate and unchanged. The TUI owns matching and presentation.

## Architecture

### Gremlin lifecycle

`Gremlin` privately owns its optional workspace and its separate scratchpad,
including their temporary-directory lifetimes. Only Gremlin and its descendants
construct, replace or transfer these owners; storage and the supervisor do not
select the worker's cleanup path. `Gremlin::workdir()` lends the original workspace
path without allocation, conversion, I/O or fallback, returning `None` only when
there is no workspace owner. It does not expose ownership or allow replacement.
This borrow differs from `cwd()`, which selects a command directory with project-root
and process-directory fallbacks, and from `status_view()`, which projects an owned
path snapshot. Scratchpad access remains operational through `ensure_scratchpad`
and `clear_scratchpad`, not an owner or path getter.

`Gremlin` owns its validated identity paired with its backing for the worker's
lifetime. `Gremlin::id() -> &GremlinId` lends that fixed value for observation;
it grants neither mutation nor authority to open a run. Validation proves ID
syntax only. Writable reopen requires a registry-issued `InactiveRunClaim`;
the registry alone owns claims, gate exclusion and live registration identity.
Parallel child selection and event/client consumers borrow the worker's identity,
while child construction derives destination identity from its existing claim.

- `Gremlin::init` validates before reserving a fresh pipeline identity through
  executor-only `state::create_first_entry`. Storage validates the component and
  exclusively creates the first directory; Gremlin alone generates candidates and
  retries `AlreadyExists`. Other I/O errors stop before workspace creation. Success
  precedes project resolution, workspace creation, backing initialization, saved
  scripts and the hermetic snapshot; downstream failure leaves the reservation.
  Persistent candidates use two-byte random tokens; ephemeral candidates use
  eight-byte tokens with process-local uniqueness and no disk reservation.
- Daemon fresh pipelines use async `Gremlin::prepare_daemon`, not standalone
  `init`. Gremlin validates first and supplies each generated candidate to
  `RunRegistry::claim_pipeline_candidate`. The registry rejects known allocation
  collisions before waiting, obtains the original exact inactive claim, then
  atomically rechecks and installs fresh allocation exclusion. Live/allocation
  collisions draw again. Only a `PipelineClaim`-derived ID reaches exclusive
  creation; `AlreadyExists` releases that candidate before retry, other I/O errors
  preserve their diagnostic. Both entry points share post-reservation assembly.
  `PreparedPipeline` privately pairs the worker and original claim; consuming
  `save_options` alone creates `ReadyPipeline`. Failure returns the still-bound
  preparation for control to await consuming `cleanup_failed_options()`. Gremlin
  fixes purge internally and uses the original claim's storage-work scope so
  submitted work retains both gate and allocation if its waiter
  disappears. Dropping an abandoned preparation destroys its worker before its
  protections; no cancellation path launches or rolls back a created entry.
  Only the registry's construction witness can unpack readiness for admission.
- `state::occupied_families(prefix)` strictly observes occupied physical families,
  including empty attempts and linked directories, without reading checkpoints.
  Only root-open `NotFound` means empty; iterator and qualifying metadata errors
  propagate. This is separate from discovery and exclusive first-entry creation.
  Storage keeps paths and attempt-name parsing private; callers own ID policy.
- `Gremlin::init_chat` consumes a non-cloneable `ClaimedChatAttempt` issued by
  the reservation's registry, plus resolved model, prompt, project root,
  environment and config. It checks authorization immediately before synchronous
  initialization, derives and validates identity from the claim, initializes
  progress and writes persistent state before runtime-config snapshot, model-client
  validation and scratchpad preparation. Late failure retains the checkpoint and
  releases exclusion without rollback or terminal publication.
  Success returns `PreparedChat`, inseparably pairing the worker with that same
  authority, allocation lifetime and original ID gate. Only a registry-constructed witness can unpack
  it in production. Gremlin creates no reservation, worktree or definition snapshot.
  The session actor alone commits fresh registration and synchronous parking with
  the matching persistent handle; its registry-only parking lease retains both
  membership and the original gate until that mutation ends. A session-only witness
  authorizes attempt binding and production fresh registration. No ID string or
  general inactive claim substitutes for chat construction authority.
  Non-driver fixtures use `claim_new_chat_for_test` or consume a genuine reservation
  with `claim_chat_reservation_for_test`, then initialize and register the opaque
  preparation with `register_prepared_chat_for_test`. Already-existing workers use
  `register_existing_chat_for_test` with a matching inactive claim. Session-driver
  fixtures exercise the actor's real attempt/commit path; test-only existing-ID
  seeding does not grant fresh construction or parking authority.
- Executor callers reopen a writable worker with `Gremlin::open_claimed(&claim)`
  for internal cleanup/recovery and claimed operations. The caller holds a
  registry-issued `InactiveRunClaim` for that exact inactive run; the claim
  supplies the ID. Read-only `GremlinView::from(id)` needs no claim; external
  land checkouts use `LandPreparation::open`. External writable construction
  starts a fresh run with `Gremlin::init`.
- Executor-only claimed child construction borrows the destination's
  registry-issued `InactiveRunClaim` before any setup and derives its sole child
  identity from that claim. The child inherits the parent's artifacts and
  environment and receives a fresh workspace, with explicit model/task context.
  After fork commands,
  parallel passes the existing claim, derived model prefix and optional rewind
  seed to `Gremlin::admit_fresh_child_claimed`. Gremlin validates claim identity
  before backing access, recovers deferred initialization cleanup once, and checks
  one checkpoint's worker identity, running status and committed definition.
  One version-matched replacement records bootstrap admission and prefix together,
  preserving all other fields. Conflicts and errors fail without retry, seeding,
  parent cursor entry or registration. This fresh admission creates no journal or
  marker edit; it is distinct from recovered-child relaunch admission below.
  The same non-cloneable claim remains held through commands, admission, rewind
  handoff and parent branch entry. Parallel runs all fresh or restored preparation,
  including awaited setup-failure cleanup, inside the borrowed claim's
  `scope_preparation` operation. Only the original mutex guard is privately shared
  as an opaque storage lifetime: that hold cannot identify, open, register or stop
  a worker. Cancellation drops preparation normally but does not unlock the ID
  until the claim and all submitted-work holds are gone. The cancellation-biased
  claim wait is unchanged. The scope ends before completed-child publication or
  registration; only the original claim protects those steps. Parallel transfers
  the prepared worker or rewind successor and original owned claim directly to
  the issuing registry's awaited child launch; registration hands exclusion to
  live membership before completion is awaited. Workers and launch tickets carry
  no preparation hold.

Construction is cheap on purpose: `init`/`open_claimed` only populate identity
and paths. Definition loading, input registration and environment resolution
are deferred to `Gremlin::init_runtime` in `gremlin/runtime.rs`.
The run body calls `Gremlin::prepare_run` first to establish logging, clear stale
invocations, recover accounting and install/position the runtime. Stage model/client
selection belongs to `gremlin/primitives.rs`, with retained agent client resolution
in `model_resolution.rs`, not runtime installation. A caller that only wants to read
metadata or `clean` never pays for the runtime.

Operational log and Watch readers inspect a persisted run through typed
accessors on `GremlinView::from(id)`, not a writable handle, store or private blob names.
The view retains validated backing without runtime setup or recovery; `status_view`
is an open-time snapshot, while log, marker, exit, tries, definition,
active invocation and usage ledger reads are live. `active_invocations()` returns typed,
sorted entries using the shared persisted running/orphan/terminal status policy, not
cached open-time status. Only recorded running status probes the completion slot with checked existence
on that exact backing; only confirmed absence permits a dead-process check. Presence
or a probe error retains running. Registered observations force running from their
checkpoint without marker or process checks. State, artifact and named log locations
are independent presentation-only values rendered by the selected backing; never
infer one from another or probe a displayed path. Listings retain the locations and
confirmed-absence fact captured by their single discovery selection.

Private Gremlin discovery owns one shared winner rule for ordinary persisted
required, optional and editable lookup and protected publication. State captures the configured root once per physical
scan, filters exact family names before reading checkpoints, and pairs each full
UTF-8 leaf key and best-effort raw object with its own opaque location. Gremlin
first accepts only a raw string `id` exactly equal to the requested ID, then
compares the full key by Rust string order, replacing only on strict increase.
Ordinary and protected selection use this same ID-before-key rule. Attempt
fields, timestamps and closed/finished markers do not affect this choice. Only the
winner is consumed; failed handoff or a vanished editable target never selects a
runner-up. Discovery JSON does not replace subsequent consumer observations.

Storage exposes backend-neutral contracts, not its concrete filesystem implementation.
`state/filesystem` and `state/durable` remain private: roots, raw file readers,
checkpoint locks and atomic byte writes stay within state. Both concrete store
implementations remain private to state; test-only fixtures provide erased
construction and opaque physical evidence. Production opens use selected backings.

Status and session query fixtures create their original persistent writer once,
return it erased, and separately retain opaque evidence of that creator's original
root spelling. Test scenarios and logical records remain in the querying suites;
physical interventions and independent display assertions belong to
`state/query_fixture`, never to a reader or worker backing. Lock obstruction and
lock-release fixtures stay in `state/durable`, with no file or guard escaping.
The feature-only compact-usage listing bridge installs its fixed record through
persistent creation and returns no storage authority or completion marker.

Gremlin owns logical ID syntax: nonempty dot-separated segments of ASCII letters,
digits, underscores or hyphens, preserved verbatim. Syntax proves neither ownership
nor permission. State independently admits literal physical keys: nonempty ASCII
alphanumerics, underscores, hyphens and dots, with leading dots reserved for hidden
entries. Adjacent and trailing dots are safe physical bytes, not valid logical IDs.

State snapshots scoped test resolvers and releases the lock before invoking them
once in order. Owned presence transfers that exact capability; owned absence or
error is final, even with usable disk evidence. Unowned requests return opaque,
single-use store or edit family requests bound to the same borrowed key. Gremlin
checks logical syntax only on that default branch, before consuming the request
to start physical enumeration, including root capture or provisioning. Ordinary
store handoff retains managed family authority and captures deletion failures
without rejecting reads;
editable handoff has no namespace authority and cannot yield a general store.
Confirmed purge remains a separate pinned observation and handoff protocol.

Catalogue policy also belongs to Gremlin: group by a nonempty recorded string ID
verbatim, otherwise the supplied stripped physical base, otherwise the whole key.
Retain the greatest full key with its object and location, then omit closed or
empty winners without resurrecting older entries. Each survivor's one raw object
supplies persisted status, cursor projection, root stage and CLI command. State
alone probes markers and renders the three independent display locations; only
successful `try_exists() == false` establishes finished-marker absence. Listing
opens no store by ID and performs no blob read, history replay, bail lookup, lock,
recovery or write. Status retains defaults and oldest-first ordering with ID ties.

Protected publication retains its physical protection rather than reopening through
ordinary discovery. `begin_successor` and `begin_durable_replacement` return
opaque `protected_publication` envelopes.
Storage supplies raw source/family observations and single-use physical placements;
only a private Gremlin child unpacks the envelopes, applies the shared exact raw
string ID-before-full-key strict-increase winner rule, and consumes an admitted
placement. Storage has no protected ID or winner policy. Journal ordering,
physical namespace admission, numbering and exhaustion checks, exact predecessor
protection, and exclusion through promotion remain storage responsibilities.
Disk successor admission compares the winner's full source path for exact equality,
without canonicalization. Durable replacement first checks canonical configured
root/parent scope, then compares filenames for source equality. These distinct
physical checks do not interpret recorded identity; no registration or callback
into Gremlin runs under storage protection.

`usage_ledger()` snapshots accounting's `NativeJournal` through generic blob and stream reads without recovery,
projection writes or runtime setup; it shares a private helper with the executor's
`Gremlin::usage_ledger()`. Keep `GremlinView` backing private; observers use typed
view methods, while raw store assertions belong to writer-side fixtures. Operational log
readers use `open_log()`, `is_finished()` and `exit_code()`. The generic
`StreamReader` implements `Read + Seek` through `StateStore::read_stream`, with
no file handle or cache. Logs exist only after the first logged record; missing
logs are retried when following, while a failed read ends the follow.
Keep persisted read decisions on `GremlinView` and
storage operations generic. Completion follows the finished-marker guarantee
below, not bus events or inferred status.

### Session chat operations

The session owner chooses the exact parked key, or the current-turn ID when no
worker is parked. Gremlin resolves the effective model: a fresh nonempty recorded
label on the parked worker wins without consulting the registry; otherwise one
registered status lookup uses that exact session key. Empty labels mean absent,
without trimming or normalization. Terminal capture shares the private recorded
label rule on its retained backing, after stop's producer and accounting barriers,
and never falls back to registry or persisted lookup.

`gremlin/compaction.rs` owns manual compaction on the taken worker: client and
backend construction, full committed-history reconstruction with saved context and
retained content, correlated accounting, the conversation's compaction request,
and successful history persistence before sparse cleanup. It accepts shared
compaction state and a supplied static fallback prompt, not supervisor prompt
construction. It returns an optional typed report only after persistence, `None`
for nothing to compact, or an owned error. The supervisor owns session selection,
eligibility and interrupted checks, then awaits guarded reinsertion once on every
ordinary operation result before constructing the wire response.

### Claimed resume

`RunRegistry::resume_run` acquires one exact-ID `InactiveRunClaim` and rejects
live membership before config or storage access. It lends the claim to
`Gremlin::prepare_resume_claimed` and transfers it through registry-private
checked top-level insertion. Fresh ready admission uses that same insertion;
resume adds no fresh allocation, options edit or first-launch receipt. Issuer,
fixed worker ID and vacant membership are checked under the insertion write guard
before any live effect. No detached wrapper or claim reacquisition intervenes.

Gremlin owns global/overlay config, persisted opening and recovery, then captures
one checked full expected-state snapshot via private `gremlin/history` on its
retained backing. Ordinary planning acquires one `CheckpointObservation`, decodes
its immutable checkpoint and owns only the required committed prefix from that
same observation. It releases the observation before folding, other backing
operations, writes or any await. Missing or corrupt committed history aborts
planning without fallback. Filesystem observation takes no writer lock and bounds
stream I/O to the requested prefix; memory retains one original data guard through
checkpoint capture and bounded prefix copying, without reacquiring any lock.
Neither reader can publish or recover. This is not a snapshot of arbitrary mutable
files: published prefixes are stable under the append protocol, uncommitted tails
are not. Known-slot zero reads require no stream I/O.
Best-effort Gremlin observers use the same acquisition and replay. Acquisition or
decode failure returns an empty map; any later failure removes only the boundary,
history and completeness fields from the decoded object. They never expose partial
folds or write back. Their lossy projections must never authorize resume, selection,
snapshot or rewind. Protected rewind instead reads once through its retained
`LockedNamespace`, including its mutable bounded reads, before staging or promotion.
Ordinary resume still merges fields into the raw checkpoint, retaining its boundary
rather than persisting a materialized duplicate. Eligibility, attempt/bail checks, committed
`definition_revision` reads, model replacement and cursor validation use that
snapshot. Running runs are rejected; done requires an explicit stage; otherwise
stopped or a recorded bail is required. Invalid model input is rejected after
eligibility; valid selections resolve against overlay config and replace the
committed definition's model selection. Validate the saved cursor even for rewinds.
Ordinary resume uses the private Gremlin definition publisher and retains its
worker and backing. Explicit-stage rewind plans cursor/history/artifact retention,
then `publish_rewind` awaits `StateStore::begin_namespace` once on that exact borrowed
backing. Its opaque `ProtectedNamespace` pairs recovery evidence with a sealed
post-settlement capture. Only the private `protected_publication::authorization`
child drives Gremlin's synchronous settlement decision; disk retains the same
writer lock through evidence, settlement and subsequent checkpoint capture,
then transfers it into `LockedNamespace`. Failed settlement permits no capture
or successor. Gremlin decodes the protected checkpoint once and replays only its
committed prefix through `locked_planning_projection`, comparing the entire map
to the expected projection. Read errors propagate; inequality fails without retry,
replanning or a release/relock gap. Only equality authorizes binding selection:
Gremlin walks requested logical keys in input order, preserving repetitions, and
classifies each from Gremlin’s private `OUTPUTS` on that same protected projection. A string
supplies its exact opaque value, including empty; null omits that occurrence;
missing or other cells, including a missing or non-object output map, select the
physical base binding. It neither enumerates unrequested outputs nor classifies
from the destination, a fresh read or the planning snapshot. Gremlin consumes that
same `LockedNamespace` through `begin_successor` with transient ordered
`BindingSelection` instructions and the prepared destination bytes and companions.
The private Gremlin publication child alone unpacks the returned opaque envelope,
admits the source using shared identity/winner policy and consumes its single-use
storage placement. Storage never compares plans or
interprets source outputs for this publication. Explicit rewind consumes an
unstarted worker under the borrowed exact-ID claim and constructs a distinct
worker only around the backing returned
by successful successor publication. Without an intervening await, it moves
runtime resources without reopening by ID, releases predecessor state, and starts
with empty accounting, no log, no transferred completion and no cached cursor.
The same private transition owns child seeding; no worker can swap backing.
The original claim remains unchanged through preparation, successor handoff and
registration.
Only the registry receives the prepared writable Gremlin; handlers receive a stage or
owned error, never a claim, store or writable handle.

With an expectation, the private Gremlin publication owner acquires one read-only
checkpoint observation and retains its owned raw snapshot and required prefix
together. It releases the observation before replay and derives the full checked
planning projection, never rereading the checkpoint after comparison. Without an
expectation it performs one plain checkpoint read and no replay.
Conditional live publication compares the entire supplied expectation before raw
planning. The private authorization child decodes the original raw snapshot once,
pairing its editable map with an opaque `VersionedPredecessor`: that very snapshot's
exact version and an opaque sealed, deferred selection. Only the private
authorization child can resolve that selection. Only then
does planning merge supplied edits, append assigned revision history using the
edited candidate, assign immutable payload bytes, mint a fresh publication ID and
encode the complete checkpoint. Neither edits, payloads nor the planning projection
can replace the original predecessor requirement. The publication-ID key is owned
by Gremlin and shared by generation and recovery, never exported by state. Definition initialization
and resume recover the exact backing before observation; refresh does not request
recovery before publication.
`begin_durable_replacement` accepts a replacement containing the sealed original
version/predecessor pair, complete encoded checkpoint, optional immutable payload
and optional reserved finished deletion, returning an
opaque protected-publication envelope. Only the private Gremlin child unpacks it
and applies shared identity/winner policy before consuming its single-use storage
placement. For every caller, disk admission refuses an already present journal
under its writer lock without settling it. Storage validates object bytes and
compares the exact original version before presenting its sealed input and physical
evidence to a non-cloneable, single-use authorization minted after family checks,
including direct placements. Acceptance is required even without an immutable entry. Disk reads the alias before
propagating a deferred selection error or validating a selected archive; only
NotFound is absence. A selected archive never falls back to that alias. Memory
checks selected backing identity first and consults alias presence only when
authorization requests a probe. Closed evidence distinguishes observed presence
from a deferred probe; its single-use pending step requires the observed answer.
Only Gremlin rejects alias-only sources or requests an exact immutable key. Storage
validates/reads that archive before producing the checked result required by the
same placement's private continuation. No mutation precedes acceptance.
If publication fails after this placement installs its journal but before successful
checkpoint rename, disk storage preserves that journal, replacing and syncing it
if missing, then transfers the original error, fresh under-lock journal inspection
and that same lock in a protected failed-precommit handoff to Gremlin. Its private
authorization child immediately runs the shared synchronous settlement decision
exactly once, retaining protection through result construction. Preservation failure
stops without settlement; preservation, inspection or settlement failure is reported
alongside the publication error.
Successful settlement still returns the publication error, not a second publication
attempt. This failure cleanup is distinct from caller recovery before observation
and from the committed marker barrier and deferred alias repair described below.
Neither conflicts nor errors trigger replanning or retries.

Rewind prepares its successor entirely in memory before calling storage: it clears
active invocations and inherits the exact source revision/history (including absence).
Gremlin selects the predecessor ID from that same expected snapshot before replacement,
using the same field rule as live planning: absence requires alias absence, a string
selects that exact archive ID (including empty for later physical validation), and
anything else, including null, is `invalid definition_revision: expected a string`.
Rewind applies selection errors immediately here; live planning defers them inside
the original version/predecessor pair until protected physical validation. It selects the bounded log and usage-row copy
slots in order, without knowing storage filenames, and owns those choices in the
required opaque namespace companions alongside any assigned replacement payload.
The same pure revision preparation code appends assigned replacement history and
mints publication IDs without invoking live publication. Executor-private
`ImmutableEntry` pairs an opaque assigned key with owned exact bytes; only state
unpacks either half. There is no public replacement payload type. Preparation failure
returns the predecessor without staging or writes. After all edits, Gremlin encodes
the complete destination object once into owned JSON bytes for storage.

Filesystem namespace acquisition binds the exact borrowed store to one asynchronously
acquired source file lock. Its sealed packet retains physical journal evidence;
Gremlin settles synchronously before the paired capture reads the immutable
checkpoint from that same source and transfers the lock to the namespace. The
capture keeps the lock alive through settlement, including errors. It retains
physical exclusion through bounded prefix reads, every staging await and synchronous
promotion. After Gremlin's planning comparison, `begin_successor` checks the
persistent padded namespace and supplies raw identity/family evidence in an opaque
envelope. The private Gremlin child applies shared recorded-ID and latest-winner
policy before consuming the placement for staging. Disk successor source equality
uses the full path without canonicalization; temporary roots have no selected lineage.
After hidden staging, strict bindings, saved-entry copies and the conditional
`fork-definition` fault, the placement presents its sealed source selection to
authorization. Only a requested presence probe calls the source alias's `try_exists`;
lookup failures propagate. A requested immutable key is validated and read even for
replacements, never using the alias. The consumed decision's checked result gates
the original placement's physical continuation. Storage never chooses from run fields
or reads alias contents as input.
It maps only the supplied copy slots to files and copies each present source unchanged
in order, propagating lookup and copy errors. It carries the archive tree and persists
supplied assigned bytes without clobbering. Storage writes the supplied checkpoint
without edits or successor
ID/history generation. Storage validates that the supplied bytes encode a JSON
object under retained source protection, without reserialization.
Hidden preparation never uses the live recovery journal. Registry bindings for the
final location, archives and aliases are prepared before the final checkpoint.
Both inherited and replacement checkpoints install the exact supplied bytes with
file and directory sync barriers before atomic attempt promotion; inheritance
uses ordinary file mode and replacement uses private mode. Any staging failure removes
the hidden attempt and prevents dispatch. Cancellation publishes nothing before
selection; queued work retains temporary storage until it drains. Inherited rewinds
carry committed archive bytes, not the editable alias.

Memory namespace protection holds a per-lineage asynchronous publication gate,
shared by clones, fresh openers and successors, but not independent or child
namespaces. It pins the selected data identity and exact checkpoint version under
selection-then-data locks. Bounded reads remember only observed prefixes, including
short-read evidence, never the uncommitted suffix. Ordinary edits remain possible;
publication revalidates identity, checkpoint version and every observed range under
the same synchronous lock order before one selection swap. A replaced or deselected
source, changed checkpoint or changed observed prefix is a conflict, not permission
to choose a new source; completed registry-only edits remain eligible for the
publication-time base read. The complete independent data/writer pair
and exact pinned successor exist before selection; no await or fallible work follows
selection. Neither backend interprets history or receives a planning expectation.

Visible definition initialization and ordinary resume retain journaled
publication, including deferred alias repair after a committed live publication.
Ordinary resume publication has a mandatory dispatch barrier under the existing writer
lock: after checkpoint durability, remove the finished marker and sync its directory
(even if already absent), then durably replace the committed journal with its marker
obligation retired. Failure at either barrier is committed, recovery-required and
prevents dispatch; it never rolls back or retries. Only alias repair and journal
removal are deferred after retirement. Definition initialization and snapshot publication have
no marker obligation and retain deferred journal-commit cleanup semantics.
Recovery uses the journal's outstanding obligation, not commit status or marker
presence, before alias repair. A retired journal leaves later completion markers
intact. One synchronous Gremlin decision serves explicit recovery, namespace
acquisition and failed-precommit cleanup. Explicit commitment skips current reads
and publication-ID checks. Otherwise Gremlin decodes current then target objects,
validates the target's nonempty publication ID before examining the current ID,
and rejects indeterminate evidence without writes. An unmatched target only
removes the journal and syncs its directory. For committed evidence, storage first
discharges only the journal's outstanding deletion obligation and syncs, even if
the marker was absent. Gremlin then parses an explicit target (or reuses the
compared target) and selects its revision: absence skips alias repair; presence
requires exactly 32 ASCII hex bytes. Storage reads that archive, replaces and
syncs the alias, then removes and syncs the journal. Recovery never rewrites the
checkpoint or journal, infers deletion from marker presence, rolls back, retries,
or continues cleanup after a failure. Both successful pending paths return
`Recovered`. Memory has no pending transaction evidence: explicit recovery is
clean without a gate, and namespace acquisition wraps its real protected namespace.

Ordinary resume and recorded parallel child restoration request a usable worker
through `Gremlin::recover_resume_claimed`, consuming an unstarted persisted worker
under a borrowed claim. Gremlin rejects a claim ID mismatch before storage access
and recovers once on the exact retained backing. Mandatory
`StateStore::begin_checkpoint_recovery` returns opaque, noncloneable
`ProtectedRecovery`, not an observation or public finish operation. Only the
private authorization child unpacks it and drives Gremlin's synchronous decision
and single-use physical continuations while the same lock remains protected.
Dropping an unconsumed handoff grants no authority and performs no settlement.
`Clean` means no outstanding publication evidence and returns the same worker;
`Recovered` means
evidence was settled (including unmatched targets) and invalidates prior observations.
Gremlin drops that worker before one `open_claimed` under the same claim,
transferring no stale fields. Storage supplies physical evidence and settlement
operations, never run-field interpretation or worker reopening.
Recovery or reopen failure returns no worker and never retries. Private
error conversions preserve each caller's diagnostics without exposing recovery
outcomes. General opens and views do not recover; fresh child admission retains
its newly prepared backing without reopening. Definition initialization, resume publication
and fresh admission require successful settlement before reading their retained
backing; neither outcome permits switching it. Refresh does not request recovery
before publication; observer reads do not recover.

Parallel owns scheduling, not worker invalidation; the registry alone creates
claims and owns exclusion. Parallel child recovery keeps the same inactive-run
claim through preparation and registration. Completed/published children skip
recovery; terminal cursor checks inspect the returned worker. Completed and
terminal children return without relaunch admission.
After recovery and config installation, parallel supplies the parent's already resolved
selection and borrowed claim to `Gremlin::apply_selection_claimed`. Gremlin rejects a
claim ID mismatch before any read, then validates the worker's string ID in one
materialized state observation before selecting its archived definition. It uses
that same observation for pinned reads and conditional publication on the exact
retained backing, never reopening by ID or reading the definition alias. Complete
serialized selection equality returns without publication or override changes.
Otherwise Gremlin transforms and validates the expanded definition, publishes once
with the resolved default model fields and empty explicit metadata, then installs
the worker override only on success. Gremlin compares the checked projection and
supplies a complete successor. Storage owns locked exact-version comparison,
journaling and durable marker removal. Errors do not retry and prevent runtime
initialization and dispatch. No selection leaves this path unchanged.
Only after successful runtime initialization does parallel ask the retained worker
for `Gremlin::admit_relaunch_claimed`. Gremlin checks the claim against its actual
identity before storage access, then durably deletes the finished marker on its
exact retained backing. Any deletion failure, including sync failure after visible
removal, blocks launch immediately: no probe, retry, rollback or reopen. This
admission is separate from journaled resume publication and marker invalidation.

### Stage dispatch

`run.rs::run_stage_scoped` is the dispatcher: `Agent` → `run_agent`,
`Exec` → `run_exec`, `Sequence` → `run_sequence`, `Parallel` →
`run_parallel`, `Done` → no-op. Scope (`a/b`, `loop~2`) is a sequence-level
concern. Every stage kind can have a `skip_if_exists` guard. Dispatch admits once-only stages durably before work; resumed admitted stages
continue without rechecking their guard. Repeating sequences check their guard
before and after each pass. `Gremlin::skip_guard_exists` in `gremlin/runtime.rs`
expands loop references and tries the expanded key first, then prepends
`artifact://` only on lookup failure;
empty/unexpandable guards and lookup errors count as absent.

Model/client selection is worker-owned in `gremlin/primitives.rs` through
`Gremlin::resolve_model_spec` and `resolve_client`. Agent client resolution belongs
to the cached-client coordinator `Gremlin::resolve_agent_client` in
`model_resolution.rs`, which delegates selection and preparation without storage access.
Dispatch retains the resolution result, including errors, across announcement and
execution; `model_resolution::stage_event_model` only displays that result.
A stage request-model option can require preparation during selection; `AgentClient`
then carries that same prepared agent and checkout into execution, without a second
checkout or resolution. A resolved model selection is the fast
path, even for a pinned stage: it uses the cursor-derived `model_stage_path`
projection, falling back to the stage name when that path is empty. Dispatch
admits the cursor before resolving the pipeline client; it must not separately
save, set, or restore model paths or display-stage fields. The cursor is the
authority for these projections and pipeline history scope. Without a resolved
selection, the fallback order is:

1. Stage's own `model:`.
2. Enclosing composite's explicit model.
3. Selected default profile's `model-by-stage` (exact → longest prefix).
4. `default-model-by-stage` runtime config (exact → longest prefix).
5. Definition `default_model`.

### Worker metadata and stage attempts

`Gremlin::save_launch_options` saves the already escaped command and optional
typed log level together before registration. For daemon launches,
`PreparedPipeline::save_options` owns this mutation and yields readiness only on
success. Control owns parsing, escaping and awaiting the returned preparation's
consuming `cleanup_failed_options()` before the persistence-error reply; Gremlin
fixes purge internally under the original claim's scope, retaining gate and
allocation through submitted storage work even if the waiter disappears.
Control never extracts worker or claim.
`RunRegistry::launch_ready_with_outcome` retains the preparation intact while
waiting for the map, then checks authority and vacancy before activating persisted
policy. Setup, membership and optional receipt installation have no suspension;
unlock precedes one correlated `RunStarted`, exclusion release and go. `Gremlin::save_model_label` receives the final
resolved string (including empty) from runtime installation or admitted chat at
the existing publication point. Model selection remains with those callers.

Private `gremlin/worker_mutations.rs` owns these metadata edits and the named
`prepare_stage_attempt(stage)` transition, on the worker's
borrowed exact backing. It validates the string ID and retains original attempt,
terminal fields and edit targets, including missing versus null. Launch merges
objects without replacing siblings and rejects non-object containers; absent
log-level input leaves persisted policy alone. Model publication edits only `model`.
Complete candidates use checked replacement; only explicit conflicts retry, with
fresh decoding and the original guards. Changed targets or lifecycle decisions
fail without another write. No history replay or setup is repeated.

Launch failure propagates after awaited cleanup, before registration or receipt.
Model failures produce one external warning with operation, worker ID and cause;
they remain nonfatal, without run-log writes, bus events or dispatch changes.
Live policy and terminal publication retain their separate owners and policies.

The serialized top-level stage turn announces `StageTransition`, asks Gremlin once
to prepare its attempt, then dispatches. Nested dispatch never selects an attempt.
Gremlin selects from one checked observation on its exact backing: a literal
`<stage>-` prefix reuses the entire saved string, including resume suffixes;
otherwise it allocates one `<stage>-<eight hex characters>` token. Missing, null,
numeric and empty attempts allocate too. Only `attempt` changes. Even reuse
requires checked replacement before cleanup. Original raw attempt and terminal
fields (absent distinct from null), plus worker identity, guard every candidate.
Only version conflicts retry with fresh candidate/version pairs, preserving
siblings and the same selection; changed guarded fields reject the transition.
Read, decode, serialization and storage errors never retry or restart selection.

After `Applied` only, reuse synchronously clears exactly the selected attempt's
bail once, outside the retry loop and before dispatch. Fresh selection never
clears a bail. Private `gremlin/stage_errors.rs` owns retirement policy;
state owns physical bail names and supplies checked idempotent deletion only.
Replacement and deletion are separate writes, not an atomic backend transaction;
they rely on the existing single-worker serialized stage turn. Attempt setup and
cleanup failures warn externally with operation, worker ID and cause, without
checkpoint contents. Both remain best-effort: no fallback, rollback, repeated
delete, synthetic bail, run-log write or dispatch failure. Actual stage errors,
Bail events and first-writer error recording remain authoritative.

### Stage-error record ownership

Gremlin owns record policy in private `gremlin/stage_errors.rs`, not storage
or state-level stage-error operations. Current-attempt recording and status lookup
first check `state.json` presence, then read a fresh checkpoint on the exact
backing. A literal nonempty string or any JSON number (including `0`) selects the
attempt suffix; missing, null, empty strings and other types select nothing.
Strings are not trimmed or normalized.

Recording requires a nonempty class and best-effort first-writer-wins publication
of `class`, `detail` and `ts` to `bail_{attempt}.json`. Current status is also
best-effort: storage or decode errors yield no record. Decoded record values are
preserved, not coerced to strings. Resume uses the explicit suffix from its
planning snapshot, without reselecting from current state, and reads strictly:
absence is allowed, but storage and decode errors propagate. Only the confirmed
reused-attempt transition described above authorizes clearing its exact record.
State supplies physical checkpoint/blob reads, publish-if-absent and idempotent
deletion; it owns neither record meaning nor attempt selection or retirement.

### Active invocation ownership

`StageInvocation` owns execution identity and boundary order, not checkpoint access.
Persistent construction takes the worker and retains only its opaque, non-cloneable
registration, without borrowing the worker across dispatch. `Gremlin` owns the exact
backing, recorded run ID, original checkpoint attempt (including absent versus null),
execution ID and expected `{stage, stage_type}` payload. It never reselects by ID.

Registration, retirement and stale reset share a private checked mutation loop:
`read_checkpoint` and `decode_object` validate identity and attempt; each actual edit
serializes a complete candidate and calls `replace_checkpoint` with that observation's
version. Only explicit `Conflict` retries, without a retry cap, using a fresh candidate
and version while preserving unrelated fields, journal boundary and sibling entries.
Other failures, including uncertain publication, never retry the mutation.

Insertion repairs absent or non-object maps but never overwrites an occupied execution
ID or adopts its cleanup. Retirement removes only its exact matching payload, leaves
missing or malformed maps untouched, and retains an empty object after the last removal.
A replacement payload is a conflict, not removal authority. An uncertain insertion write
retains cleanup responsibility only after observing a vacant key and attempting publication;
retirement is a separate cleanup operation, not an insertion retry. Initial read failures,
identity mismatches and occupied IDs grant no cleanup authority.

Drop synchronously consumes retirement before publishing inactive, including abort,
unwind and never-polled task destruction; it never spawns cleanup or waits on async
locks. The existing chat producer must outlive guard destruction, and its single guard
moves through the admitted producer barrier without registering again. Every failed
mutation reports operation, run ID, execution ID when applicable and cause through
external `log::warn!`. These display-only failures remain nonfatal: they do not write
run logs, emit extra events, suppress boundaries or alter stage errors.

Named `Gremlin::clear_stale_active_invocations` resets precede accounting recovery and
fresh chat registration. Registered redrive uses `TerminalOwner`'s named reset under
its existing membership/producer exclusion before token replacement. Reset removes
the entire key, including malformed values; a missing key needs no replacement. On
conflict it rejects a changed invocation map rather than erasing newly admitted work.
Reset failures preserve startup, redrive and accounting outcomes. Terminal publication
remains a separate decision and clears the key with the terminal fields in its guarded
transaction.

### State and artifacts

`Gremlin::bind_argument` owns bootstrap source interpretation: absent or empty
values do nothing; existing absolute files or relative files under `project_root`
are copied; other values are inline UTF-8 bytes. It never resolves relative values
against the daemon cwd. `bootstrap::run_definition_bootstrap` owns launch-only
binding timing before launch commands and source-default merging, with supplied
stage inputs taking precedence. `Gremlin::run_applicable_bootstrap` in
`gremlin/runtime.rs` owns eligibility and execution, skipping runs without a worktree and explicit/cursor resumes;
forks run only per-worktree commands, not launch bindings/commands/outputs.
`gremlin/bootstrap_outputs.rs` owns output checkout preparation and import through
`Gremlin::prepare_bootstrap_outputs` and `import_bootstrap_outputs`.
Bootstrap output substitutions name private
temporary checkout slots, not persistent registry paths. Keep the checkout alive
through both launch commands and per-worktree commands; only after both succeed,
import produced regular files into the main store, on launch only, not in parallel
children. Missing required outputs fail with their names; absent optional outputs
remain unregistered. Preserve launch-only substitution, shell quoting, pre-created
parents and normalized-name conflict checks. Later consumers use artifact bindings,
never saved slot paths. Storage only places bytes or copies files.

Ordinary child seeding belongs to private `gremlin/binding_edits.rs`, which checks
logical destination syntax before observation. Storage's required
`StateStore::observe_binding_source` independently validates the physical destination
key, then removal blob name before reads or effects. Raw observation grants no
staging authority. Its opaque `BindingSource` owns one strict base
and raw checkpoint pair with a single-use physical continuation. Disk reads the
strict base before the optional checkpoint; memory decodes them in that order under
one data guard. Only genuine checkpoint absence supplies an empty object; malformed
present bytes fail the observation.
Dropping this observation does no destination work. Gremlin immediately consumes
its executor-only parts, applies Gremlin’s private `merge_outputs` once, then consumes the
paired continuation with the complete effective map, including when empty. Storage
never receives the raw object back. The continuation retires the marker only on
the destination (even when absent). Ordinary disk seeding copies the artifact directory
when present, then relocates only selected registry entries, not just selected files.
It preserves aliases, canonical suffixes, external strings and inline independence;
source locks never span awaits. Disk rejects source aliases and may reuse a
persisted destination; temporary sources get temporary children. Memory gets a
fresh empty destination with no checkpoint until initialization installs one.
Storage returns an opaque, non-cloneable
`StagedBindingNamespace`, not initialization authority or extractable parts. It
privately retains the complete relocated source map, reserved destination writer
and exact `Box<dyn PreparedNamespace>`. Disk reserves the owned exact destination
clone while it still shares source writers, then assigns the private child's future
operations an independent group. That clone retains the same root and source
registration through the edit and drain. Memory reserves only on its fresh
destination's own group after marker deletion. Gremlin immediately consumes the
staged result with its executor-only `submit`, without intervening work or await.
Gremlin's sole synchronous job first locks and strictly validates both destination
inputs, discards only the checked base, then installs the complete relocated map
with output reconciliation. Even empty bindings or a complete replacement must
validate a reused setup checkpoint; read and install errors fail before initialization.
Storage schedules that job once on the retained reservation with its exact destination
and original lease, keeping the prepared box in the awaiting future, never the job.
Only successful submission releases that same box. Dropping before submission
releases the reservation and destination; abandoning the await drops the private
box and signals cancellation. Queued or running captures and backing, including any
temporary root, remain under the original drain permit through release. Job or join
errors yield no authority, retry or rollback; an admitted disk write may still finish
after abandonment. No public staging caller can submit a job or obtain an unseeded worker.

Checkpoint initialization belongs to that `PreparedNamespace`, not to an ordinary
erased `StateStore`. Fork installs bindings before its parent raw read; initialization
remains a distinct exclusive interval, with best-effort definition continuity never
authorizing the earlier edit.
Its synchronous `begin_initialization` acquires one exclusive interval on the exact
backing before any continuity read and retains it through consuming `install` or
drop. Reads preserve raw bytes and real errors; a failed read does not release the
interval. Installation validates a complete object and installs the supplied bytes
exactly, without predecessor validation, recovery, retries or runtime work. Drop
publishes nothing. Separate backing operations while held can deadlock; never await.
Filesystem uses its checkpoint advisory lock and durable file replacement; memory
holds its original data mutex and installs the exact byte image into the checkpoint
blob entry.
Filesystem construction uses this same initializer with the supplied independent
image, without reading old state. Only after successful initialization does a fork
upcast the original prepared box to `StateStore`, preserving backing and writer group.

Ordinary checkpoint edits use observed exact versions and conditional replacement;
registered publication, locked append, observation and protected rewind retain their
separate admission and lock protocols. Filesystem registry edits take registry then
checkpoint locks; initialization takes only the checkpoint lock. Definition
publication, including recovery and predecessor-aware revision append, is not initial
checkpoint installation. Disk checkpoint mutations are atomic replacements; successful
durable operations sync both file and containing directory, while an error after rename
can leave new bytes visible. Ordinary disk checkpoint reads are lock-free snapshots.
The state-private `durable::write_state` exists only for physical fixtures under test
or store-test-support; it is not an external writer or trait method. `StateStore`
unifies conditional state I/O and the artifact registry so tests can substitute an
independent memory backend.
Checkout is executor policy, not a storage backend or forwarding store.

Memory's sole live checkpoint is the `state.json` blob entry, addressed by the
state-private key in `blob_names`. Ordinary default construction seeds exactly
`b"{}"` once before exposing a fresh backing. Empty construction, used for fresh
staging and deliberately absent fixtures, creates the selected backing, writer group
and publication gate without entries. Cloning, reopening, reading, deletion and
promotion never seed a checkpoint. Raw blob and published stream operations see and
change this same image, including arbitrary malformed bytes; buffered stream bytes
remain invisible. Owned snapshots retain their bytes without parsing or replay.
Missing required reads return NotFound, while object decoding rejects malformed or
non-object images. Exclusive edit acquisition and locked progress object reads
retain disk's strict UTF-8 semantics. Selection and its publication gate outlive
individual images; deleting the raw entry does not detach that backing.

Private `gremlin/artifact_reads.rs::ArtifactReader` borrows only the exact retained
`&dyn StateStore`; construction does no work and gives no write authority. Each call
observes fresh owned base/checkpoint inputs and applies the shared merge once,
without history replay, recovery, payload probes or a cross-call snapshot promise.
`lookup_inputs` is forgiving, including on pinned disk: base and checkpoint failures
independently contribute empty inputs. `checked_binding_inputs` is strict: base first,
then optional checkpoint with strict object decoding; genuine absence is empty.
Memory reads the base first and decodes the optional checkpoint second under one
data guard, released before payload I/O or await. Forgiving reads independently
tolerate each failed input; strict reads tolerate only genuine checkpoint absence.

Payload and metadata observations each pair their inputs with a borrow of the same
physical reader. Only `ArtifactReader` consumes them; their separate access traits
prevent forgiving metadata observation from granting payload access. Payload
observation is forgiving on ordinary disk and memory, strict on pinned disk. The
reader resolves the key from that observation, then invokes only its paired payload
access, with no preliminary lookup. Missing bindings or referenced files return
`MissingArtifact` with the original key. Disk retains descriptor-pinned local reads
and never falls back to pathname access after pin classification/traversal errors.
Both stores share the state-private path reader; memory alone decodes its strict
percent-encoded binary format. Payload contents are never followed as URIs.

`ArtifactRead` remains the narrow `data_uri`/`content` interface, implemented by
`ArtifactReader` and independently by checkout, never by a blanket store adapter.
Content decodes one byte read with shared UTF-8/dotted JSON selection.
Gremlin's `optional_content` hides only `MissingArtifact`, not generic NotFound,
storage or decoding failures. Checkout reads actual local bindings, not run bindings.
Live pinned bindings come from fresh reads on the retained pin; captured pin identity
or status evidence is not a current registration lookup. Readers are constructed at
the exact borrow, never exposed through worker, view or direct-result getters.

Private `gremlin/binding_edits.rs` owns explicit byte, file and captured publication
on a borrowed `&dyn StateStore`. Its operations return the placed binding only after
one protected owner registration succeeds. `StateStore::place_bytes` places exact
bytes, including empty or non-UTF-8 payloads, and returns an opaque binding without
reading or editing the registry. Text owners encode bytes and borrow the selected
backing at its consumer. A worker's selected Arc is private
to Gremlin and its descendants. Creation transfers the selected box directly to that
Arc without another selection. Gremlin alone clones it, retaining it for
its own deferred work and fixed test arrangements or assertions. Supervisor tests
use those named Gremlin operations and independently proven `state::AttemptPin`
physical checks, never a worker storage handle. The sole shared `executor::test_harness`
module is re-exported from a test-only Gremlin child, so worker construction and
JSONL usage observations remain inside that privacy boundary. Named fixture storage
preparation belongs to `state`: original Sandbox or TempDir owners bind layout,
writes and direct opens. Gremlin supplies logical checkpoints and assembles workers
privately; no worker constructor accepts an arbitrary storage path. Fresh managed
builds create an unused first attempt before seeding and opening it; log-reader
preparation opens before its one-use bound seed is installed. Reconstruction selects
once through the resolver and installs that same box. Storage assertions accept
borrowed stores, not workers.
The ChatGPT test observer retains
only a weak backing reference between callbacks, with an opaque per-response
isolation guard. `gremlin/conversations.rs`
owns conversation scope, serialization calls and writes on that same backing;
`run_agent.rs` only invokes the worker's begin/restore/persist/cancel operations.
Pipeline history uses the loop scope and cursor-derived stage path, resets its slot
before fresh work, and restores only on cursor resume. Chat history retains its
committed-prefix baseline for deltas, uses replacement after compaction, and
preserves best-effort persistence/cancellation behavior. `chat_conversation.rs`
provides chat serialization/history/compaction storage helpers, not runner policy.
Filesystem placement validates and canonicalizes the URI path and retains warnings.
Each destination directory creation, byte write and file copy is a separate
lifetime-capturing blocking submission with owned inputs and the actual destination
root retained. Existing await boundaries, containment checks and copy permissions
are preserved; read-only metadata and canonicalization remain separate. Memory only
encodes the exact bytes in its binary inline format. `StateStore::place_file`
defaults to reading the file and awaiting byte placement; disk copies directly.
Placement precedes writer reservation and is not a registered checkpoint edit.
A later conflict, failure or cancellation does not undo disk writes, but abandonment
never advances placement to its next operation or registry registration.
For captured publication, Gremlin passes the opaque value to
`state::contracts::place_captured_binding`: absolute files use file placement;
strict uppercase percent-encoded binary values are decoded and byte-placed,
including empty bytes. Unsupported forms fail. There is no current-binding lookup,
recursive interpretation or registration in that helper; the owner registers once.

`ArtifactReader::copy_bound_to` exports an exact bound payload to a caller-owned private
path with an existing parent, distinct from the source. The reader selects once from its paired
payload observation; only an unbound key returns false without touching
the destination. Missing sources, invalid inline data and I/O failures are errors.
Pinned disk copies from its retained file descriptor with source permissions;
ordinary disk and external files use `tokio::fs::copy`, retaining relative-path
interpretation and permissions. Memory alone decodes its inline binary
format and writes those bytes, without a memory guard across I/O. No remote fetching,
text conversion, payload URI following or source registry mutation occurs.

`Checkout::new` borrows an `ArtifactReader` without retaining it and validates every
requested key before allocating files or exporting bytes, stripping leading slashes and rejecting empty filenames, traversal and
other unsafe paths. Exact-key slots preserve nested URI filenames beneath the
canonical private artifacts directory. Each distinct key gets exactly one source
`copy_bound_to` call. Successful exports become actual local bindings; unbound keys
remain admitted output slots without placeholder files or registration. Errors
propagate and drop the incomplete workspace. Checkout owns its `TempDir`, admission
slots and bindings, not a store or writer group.

`path_for_uri` checks admission and returns the slot, not a binding. `keys`,
`data_uri` and `localized_file` expose actual registrations only. Writing a file
does not register it; local `commit` checks admission, accepts only the prepared
path, permits identical repeats and rejects arbitrary bindings. Local registration never
mutates the source store. Admission controls artifact operations, not arbitrary
shell access through an OS sandbox.

`LandPreparation::prepare` uses this private checkout for committed-input command
and filepath substitution and never publishes edits. `LandPrepared` owns the
checkout and must stay alive through shell completion; dropping it removes files.

Private `gremlin/artifact_reads.rs` owns the single `OUTPUTS` key and
`merge_outputs` rule. Gremlin shares it across ordinary reads, child selection,
explicit edits, progress planning and confirmed opening. Strings (including empty)
replace, null removes, other cells leave the base untouched; absent/non-object
outputs contribute nothing. Protected rewind uses the same key but retains its own
ordered protected selection rather than a whole-map merge.

Private `gremlin/binding_edits.rs` owns conflict and reconciliation policy, separate
from output-batch collisions. For a single binding it merges the protected raw
checkpoint into the checked base exactly once, accepts absence or exact repeats,
and otherwise returns boxed `StateError::Other(DuplicateArtifact { ... }.to_string())`.
Only placed payloads may replace a different effective binding in the same physical
slot; equality is checked first, so a different inline payload is never diagnosed
as identical. The shared strict insertion logic logs keys only, never inline strings.
The test-only opaque fixture bind uses that same insertion logic, with no placement
or slot replacement; no production raw bind or arbitrary edit hook exists.
Ordinary child seeding substitutes the complete relocated map, never a union with
destination bindings. Both operations share final reconciliation and consuming install,
not a callback or edit-command API.

Every successful edit, even an identical bind, reconciles an original output object:
every existing cell, including ignored cells, becomes the final string or null when
absent. No override keys are added; unrelated checkpoint fields are preserved. An
empty or unchanged object still supplies the whole checkpoint. Missing/non-object
outputs supply `None`, never a synthesized checkpoint.

For ordinary single-binding edits, Gremlin reserves an owned exact destination
through `reserve_checkpoint_writer` and submits one blocking job through
`RegisteredCheckpointWriter::submit`. Child seeding instead consumes the opaque
`StagedBindingNamespace::submit`; storage uses its retained reservation and gates
release of the exact prepared box on success. Both operations schedule the owner's
job, not storage-defined registry policy or a callback over destination state.
The job synchronously calls
`CheckpointDestination::lock_registry(lease)`, computes complete images, and consumes
the guard without awaits, separate backing calls, unlock/relock, retries or a new
execution token. Acquisition transfers `RegistryObservation`: one owned checked base,
one owned raw checkpoint object (without history), and a `Box<dyn LockedRegistry>`.
There are no getters. Real absence yields empty maps; malformed maps, dangling
entries and I/O errors propagate. Dropping without install publishes nothing.
`same_payload_slot` is pure physical identity: disk exact string equality; memory
equality or both strings beginning with the existing binary prefix, without decoding
or lookups. Storage never decides how an edit changes run outputs.

Memory holds its exact shared data mutex, checks the lease after locking, reads the
strict base, then strictly decodes the optional checkpoint from its byte image.
Neither lineage gates, selection locks nor
observed versions authorize the edit. The guard remains held through the inline-slot
decision and installation. There is no separate registry or payload map: the base
is the registry blob. Both stores use one state-private full string-registry encoder
through `Map<String, Value>`. All fallible preparation precedes one final check of
the original lease immediately before mutation. Memory encodes both the registry
and any supplied checkpoint map before that check, then inserts the registry blob
followed by the optional checkpoint image under the same guard, without another
fallible step or cancellation check. `None` preserves absence or the exact prior
checkpoint bytes. Read, planning, encoding and admission failures
install neither image.
`state/blob_names.rs` alone owns the physical reservation: generic
`publish_blob_if_absent`, `delete_blob` and `append_stream` reject the base registry
and reserved history stream before side effects, even when absent. After ordinary
name validation, the first non-current-directory component is compared with ASCII
case-insensitive equality; descendants are reserved, unrelated nested basenames
and similar prefixes are not. Both backends use the shared write validator;
generic reads and dedicated, guarded registry operations remain available.
`state/artifacts.rs` owns filesystem registry acquisition and installation;
`state/staging.rs` implements the destination method through that private helper.
The owned registered destination retains the root through queued and running work.
Disk checks the lease before creating registry parents, takes registry then checkpoint
locks, checks again, reads strict base then optional raw checkpoint, and retains both
locks through installation. It encodes the registry and optional checkpoint before
final admission, durably replaces registry first then optional checkpoint with no
intervening cancellation point, and returns the original error even after partial
persistence. There is no rollback. `None` never writes checkpoint bytes. Registry
editing does not call output staging's `prepare`, even with an empty source list;
that separate protocol stages private outputs and requires history append.

`state::contracts::BindingSelection` is the physical publication vocabulary:
`Base { key }` uses only the checked base map and skips a missing key;
`Supplied { key, binding }` uses only the opaque supplied string, regardless of
base presence or value. Its shared state-private resolver has no checkpoint,
JSON, I/O or retained state. Both backends read their strict physical base once
at staging time before resolving any instructions, even for empty, entirely
omitted or supplied-only selections. Absence is empty; malformed data and read
failures abort publication. No checkpoint overrides are merged into this read.
Instructions retain input order and repetitions through physical processing,
with existing final map insertion semantics.

Filesystem staging reads the base after hidden setup and final artifact-root
calculation, before resolving artifact sources. It retains checkpoint exclusion
without acquiring a source registry lock: explicit edits take registry before
checkpoint. Both instruction kinds undergo the same suffix validation, local
copy and alias relocation rules; external spellings remain untouched. After registered
payload copying, a separate registered hidden-destination job uses the same exact
locked acquisition (both checked reads) and consumes `install(selected_map, None)`.
This fresh private destination has no predecessor checkpoint to reconcile: hidden
seeding never interprets outputs or writes an intermediate checkpoint. Its root
remains alive under the shared writers through cancellation and drain. Memory
reads the current base inside its selection-then-data critical section after
source identity, exact checkpoint, observed-prefix and destination-object
validation. Completed registry-only edits remain visible without a new version
check, retry or earlier registry snapshot; opaque values, including inline
binary bindings, remain unchanged. Backends own protection, physical payloads
and promotion, returning the exact prepared successor without fallible work or
suspension after selection.

`read_checkpoint()` returns a fallible snapshot with an exact-content version;
`replace_checkpoint(&version, bytes)` conditionally replaces that checkpoint only
when its current contents still match. Comparison and replacement use the same
existing writer lock as other state mutations. Successful replacement is durable
through file sync, atomic rename and directory sync before returning. Forwarding
test stores delegate both operations unchanged; storage does not interpret
checkpoint fields or own lifecycle policy.

`Gremlin::publish_primitive_outputs` in `gremlin/progress.rs` receives exactly the
produced keys returned by a successful local agent or exec commit, never inferred
from checkout keys, bindings or permissions. After successful local commit, runners
transfer the exact owned checkout and supply only stage-specific storage error
conversion. Gremlin checks its cancellation token before observing its own current
cursor, follows only enclosing sequence child frames, and resolves each selected
key once through the checkout's `ArtifactRead::data_uri`, preserving order and
duplicates without interpreting the opaque URI. Resolution and destination failures
share the runner's once-only stage-specific conversion. Gremlin submits the
checkout with owned key/URI pairs on its exact retained backing with that same
token, including for empty produced lists. This is one exact produced-output and
cursor-completion publication, not a merge of checkout bindings or inputs. The
registered job retains the checkout
through locked installation or any early return; abandoning the caller cannot
remove queued or running source files.
Submitted captures drop before registration releases, even on queued abandonment.
Storage and forwarding stores carry the token through the final post-lock commit
check; late storage failures retain the caller's stage context rather than becoming
early cancellation.

Branch publication in `gremlin/workspace.rs` flushes accounting first, then checks
exactly the branch path from the parent's current cursor, including an empty path.
Only boolean `done: true` skips publication without touching the retained child.
Otherwise Gremlin lists that child's exact backing once and uses the same resolver
for every key. After resolution, Gremlin assigns each primary as
`artifact://{child name}/{key with exactly one leading artifact:// removed}`
and preserves the original key as its alias, submitting ordered triples even for
empty batches. Gremlin's common publisher reserves one registered writer on the exact
backing and submits one owned job. Storage receives only ordered source strings,
not keys, cursor paths or publication policy. Its destination capability prepares
payloads before locking and returns ordered destinations and a consuming locked
checkpoint capability. Gremlin pairs destinations positionally, rejecting a wrong
count, reads the mandatory raw checkpoint and applies the shared exact-path done
predicate for branch batches before requesting the lease/token-checked base registry.
The private Gremlin planner calls the shared `merge_outputs` once on the checked base
from that locked observation, then keeps the effective map fixed during ordered
selection. Gremlin owns collision policy: alias-bearing items skip the entire item
when its primary is effective or already accepted, otherwise binding the primary
and its distinct alias, if free in both maps, to the same staged destination.
Primitive items reject primaries in the effective map, even identical bindings,
using `DuplicateArtifact` with the effective value and incoming source, not the
destination. Repeated fresh primaries keep the last destination.
After selection, Gremlin creates a missing `published_outputs` object or rejects a
non-object even for empty or wholly skipped batches; primitive collisions take
precedence over that map error. It extends the candidate's object with accepted
destinations, preserving unrelated cells, and passes only this batch's accepted
bindings to its local completion planner. The pre-advance history entry, completion
and whole-checkpoint encoding stay together before one consuming storage install.
Planning errors install nothing. There is no separate registry write or second
advance. Only accepted bindings reach completion history. The batch distinction
remains with Gremlin's job for the locked done recheck, including empty branch batches.
The unlocked parent retry check avoids touching removed child sources; Gremlin's
authoritative locked done recheck prevents duplicate commits. A stale false may
still cause redundant staging or a source error before that locked recheck.

`Gremlin::enter_cursor` and `Gremlin::complete_cursor` own entry and completion
meaning, checked snapshot decoding, planning and conditional publication on the
worker's exact retained backing. Storage never reopens by run ID or interprets
cursor fields. Private `gremlin/progress.rs` owns the four frame/path builders,
compact entry contents, target traversal, occurrence guards and transition rules.
Run and parallel drivers supply their existing stage/path inputs through Gremlin's
executor-only builder exports. Its local `plan_entry` records the resulting entered
cursor; `plan_completion` records the pre-transition cursor with the supplied
history outputs, then advances the frame once. Ordinary completion supplies an empty
map without creating or validating published bindings; output publication supplies
only its newly published bindings while retaining the full merged checkpoint map.
Both planners call private `gremlin/history::prepare` to select opaque slot zero
and encode the supplied entry exactly once as compact JSON plus one newline.
An absent boundary means zero; a present boundary must be a JSON u64. The candidate
boundary advances only after the append's checked end succeeds. Gremlin owns the
single candidate and its projected stage timestamp; storage owns physical slot/name
resolution, nonempty suffix enforcement and checked append arithmetic.
Entry replaces only the target in its existing object parent, never inventing
ancestors. Timestamps change only when the projected stage path changes.
Replay lives in private `gremlin/history.rs`: it validates committed entries before
folding into a candidate, preserving prior inline entries and committing only after
full success. Only empty-output observations at the same named path and ancestor
iterations deduplicate, ignoring leaf iteration; output-bearing entries remain
ordered and immutable. Writers never replay history.
`replace_checkpoint_with_append` is required of every store and delegated unchanged
by wrappers. Physical history stream names, slot mapping and checkpoint/history
reservations remain solely in state; no filename reaches Gremlin. Generic blob and
stream writers must not bypass those reservations. Absent boundaries leave decoded
objects untouched; zero removes only the boundary without requiring a stream or
validating inline history. Positive boundaries read only the committed prefix.

For conditional entry and completion publication, the backend validates the append
before locking and checks the exact checkpoint version under the writer lock before
any mutation. A conflict writes nothing. Output publication instead uses staging's
installation owner, which holds registry then checkpoint locks through append,
replacement and payload retention.
Gremlin passes the pure progress planner's encoded candidate and prepared append
to the owner's consuming install; staging uses the state-private locked append
operation without acquiring another lock. Both paths use that same filesystem
operation to select the reserved sibling file, preserve the committed history prefix,
remove only an uncommitted suffix and sync the new suffix before checkpoint
replacement. Staging rechecks its original writer lease and cancellation immediately
before replacement, after append success. Private `state/staging.rs` prepares ordered
payload destinations before either lock, then acquires registry followed by checkpoint
and retains both actual guards. Its non-cloneable owner borrows the exact destination,
writer lease and token option for its lifetime; no paths or guards escape. Gremlin
pairs the returned destinations positionally with its original targets and sources.
The owner stays in the same registered blocking job through its consuming checkpoint
installation; it sees no bindings or cursor information and never reacquires locks.
For both output kinds, it retains payloads once checkpoint rename succeeds, even if a later probe,
directory open or sync fails and even if the checkpoint cannot be reread. The private
durable replacement reports actual rename success; staging owns retention without
read-back or visibility inference from I/O errors. Skipped publication and failures
before rename clean staging automatically; post-rename errors propagate unchanged.
Memory publication stages absolute file sources as self-contained binary data URIs,
percent-escaping every byte with uppercase hex; non-file strings pass through
unchanged. One borrowed data guard spans raw and checked base reads, append and
final lease/token admission before installing the exact supplied checkpoint bytes.
An uncommitted appended suffix is not rolled back on admission failure. It shares
the conditional append helper and never acquires filesystem destination locks.
Append or checkpoint durability failure propagates immediately, may leave an ignored
suffix, and does not promise rollback. Entry and completion share the owner's
checked publication loop and retry only explicit version conflicts, without a retry
limit. Each retry uses a fresh version, boundary and newly planned suffix. The first
decoded observation remains immutable: run identity, attempt, ancestor structural
fields and the entire target must still match it (including absent versus null).
Root operations require the entire cursor unchanged; independent sibling branches
and unrelated checkpoint fields can merge. Read, decode, planning and write errors
never retry, even after a possible rename. Neither operation replays history or
publishes a finished marker.

Completion calls stay at their existing ordering points: resumed-done and guarded
skip advancement, successful nonleaf advancement, successful root completion before
the worker accounting cut, and the parallel fixture's branch completion. Output
publication, cleanup and terminal-marker ordering are unchanged. Entry stays at
dispatch's existing fresh-frame, sequence-position and guarded-admission points;
fresh entry does not imply admission or bypass a guard. Parallel dispatch enters
only missing branches at exact branch coordinates, and records the claimed child
ID only after fork commands, admission and rewind seeding succeed. Checkpoint
retries never repeat scheduling, commands or cleanup.

`Gremlin::resolve_parallel_try` validates and selects the group frame from the same
checked candidate it publishes. Ordinal reuse preserves branches and unknown fields;
allocation uses the maximum valid ordinal for the group across all usage scopes.
The frame ordinal and exact scoped `parallel_tries` record commit atomically in one
candidate. On conflict it recomputes allocation from fresh tries, rejecting a changed
same-scope record. Both ordinal resolution and `finalize_parallel_group` guard the
entire group occurrence, including branches. Finalization sets only `finalized` on
the selected frame, after join, and child cleanup is consumed only after successful
publication; failed groups are not finalized.

For live log-level changes, `TerminalOwner` reads a fresh checkpoint, edits only
`log_level`, and conditionally persists the replacement. It retries only a version
conflict, re-reading and re-merging each time; read, write and durability errors
propagate immediately. Resume and rewind do not gain automatic retries.
The registry only serializes operations and activates the prepared result after
persistence succeeds; it does not merge checkpoint fields or activate on failed
persistence.

RunLog, accounting and Gremlin readers select opaque executor-only slots; state
alone resolves their physical names. `AppendSlot::SLOT_0` identifies the ordinary
log stream, not authority or a stored writer. It delegates append, exact range
reads, live readers and display to the supplied store. Reserved replacement slots
select the accounting checkpoint and rows; namespace copy slots remain copy-only,
ordered log then rows if present. Protected history slots never grant ordinary
append access. RunLog owns lazy writer acquisition, tail sealing, batching and
durable acknowledgements. Accounting owns record interpretation, replay offsets
and projection policy; slot resolution interprets no records or missing-data policy.
Catalogue locations resolve display names inside state without opening a store.

Named blobs are whole values, never file-like handles. `read_blob(name)` blocks
and returns all bytes; a missing blob is a NotFound I/O error.
`publish_blob_if_absent(name, bytes)` validates the name and atomically publishes
a complete blob without replacing an existing winner. For an established backing
root, `Ok(true)` means complete bytes and name, including nested directory links
under that root, have passed durability barriers. Root provisioning stays with
its existing owner. `Ok(false)` means only that another entry occupied the
destination at the atomic create-if-absent decision; it never replaces that entry
or certifies its durability. `delete_blob` validates the name and succeeds after
durable removal or confirmed absence, syncing an existing containing directory
even for an already-absent name without creating missing parents. Failures return
`StateError`, not a collision or retry signal. After link or unlink, a sync error
can leave the change visible with durability uncertain; errors do not promise
rollback, absence, or continued presence. Neither operation isolates callers from concurrent deletion,
replacement, or recreation. In-memory stores provide atomic visibility, not
persistence beyond their lifetime.
`try_exists` validates the name and checks presence without reading contents,
preserving lookup errors; `exists` is the shared lossy false-on-error convenience.
`state_uri_display`, `artifact_uri_display` and `blob_uri_display` describe the
backing's independent locations for presentation only, including directoryless stores.
`gremlin/definition_read` owns committed definition selection on retained backing.
Live reads select from one checked checkpoint observation; worker planning reads
select from the supplied state object. State's `read_definition_archive` validates
an explicit revision ID and reads its immutable bytes, without selecting a run
revision or consulting the editable `definition.json` alias.

State's private `command_storage` owns saved-entry and command-stream physical
addresses. Gremlin selects saved-script ancestry and workspace log slots; saved
entries retain their exact listed keys for reads and validate relative destinations
lazily. Hidden successor copies share state's saved prefix without materialization
filtering. Tool runtimes retain only cloneable `ToolStreams` authority on the exact
worker backing, not a worker or a general store; tools own UUID generation and validation.

Command logs are append-only streams.
Exec, bootstrap, fork, clean, and parallel join callers select an opaque workspace
append address and pass `Option<Box<dyn StreamWriter>>` to
`run_logged_commands`; failure to open the log remains nonfatal. State alone maps
these addresses to stored names. The runner owns one stream for header → live output →
footer, flushes output for concurrent `read_stream` byte-range readers, and
awaits close before returning. `write` may buffer; `flush` publishes; `close`
flushes and releases. One writer owns each stream. Drop keeps flushed bytes and
releases ownership after any in-progress flush ends.
Repeated invocations append without truncating. Before terminal completion,
drain in-flight store writers, including writes whose callers were aborted.
`StateStore::drain_writers` is required and wrappers forward it unchanged to the
same backing. Both filesystem and memory backends use private `state/contracts/writers.rs`:
reserve the owned exact destination before blocking-pool queueing; clones and stream writers
share the backing's registrations. The queued job checks its original lease before
running; a dropped future closes that lease while its registered captures remain
owned by the job. Join failures retain the scheduler's `StateError::Other` mapping.
Dropping a calling future cancels queued and
post-lock mutation admission, not an already admitted publication. Release every
job capture, including temporary backing ownership and stream locks, before its
drain permit. Drain waits for these jobs; it does not permanently close admission.

State's executor-private `storage_work_scope` accepts only an opaque lifetime owner
and an existing future, polled inline. Its private task-local composes nested owners
and restores the enclosing context across yields, return, cancellation and unwind;
sibling polling outside the scope inherits nothing. The storage-private submission
mechanism captures the active chain synchronously before blocking-pool queueing,
never on the blocking thread. Captures drop before the ordinary drain permit, then
the lifetime hold. Results, including errors, transfer the hold without a gap into
an owned completion: an abandoned result drops before its hold; normal delivery
unwraps inside state under the active scope without permanently retaining it on
the returned value. Drain permits end with the job, not result consumption.
Independent flock acquisition also captures the chain and privately retains any
temporary root through lock handoff or abandoned file disposal. Separate source,
child and hidden-successor writer groups do not provide destination exclusion.
Nonhistorical retained-input import nests the checkout owner inside the exclusion
scope, keeping temporary sources until import and its last physical copy finish.
Neither scope grants mutation admission: original claims, leases and all existing
post-lock checks remain mandatory.
Companion checkpoint publication checks cancellation after the writer lock and
before mutation, never between companions or before the final checkpoint once
admitted. Finish that ordered publication or propagate its storage error.

**Finished-marker guarantee.** If the completion marker exists, the attempt is done: every blob publication has completed, every stream the run started is flushed and closed, and its terminal fields are set. This ordering applies to success, failure, stop and kill, but does not promise infallible persistence. The run joins every writer it starts before terminal publication; stop and kill also wait for the run task and its log writer. Never detach store-writing tasks. Out-of-band writers are not covered.

`Gremlin` owns the private completion and closure slot choices, the single active-invocation checkpoint key, terminal-field meaning, run-error recording, persistence ordering and marker-collision policy. Storage alone resolves marker and diagnostic slots and raw checkpoint-byte addresses to physical entries; catalogue discovery interprets read-only slot probes. Durable completion invalidation uses a distinct reserved deletion, not ordinary marker deletion. After channel/log setup and before dispatch or parking, `transfer_registered_completion` transfers one non-cloneable `TerminalOwner` to registry membership. It retains the exact backing store, the shared lazy accounting `OnceLock` (including collectors initialized later), and the same run log. Abort may destroy the worker without destroying terminal authority; no returned worker is needed for cleanup. Membership retains no second writable store: observation and named registered writes go through the owner. Its synchronous capture only retains owned identity and shared backing; consuming projection happens after the registry guard is released, including input classification. Status errors do not prevent other reads on that exact backing.

The private borrowed execution body prepares, executes, completes a successful root cursor, establishes the worker accounting cut, emits the finished event, reaps clients and emits final usage in that order. The cut returns its adjusted exit and accounting result; it never drains, closes or publishes. Lifecycle reaches this body only through `drive_registered`, guarded by transferred authority, retaining separate execution and cut results for panic and bail handling.

The owner consumes itself through `finish`: drain writers on the exact backing, release its lazy accounting slot, close/join the log, apply its concrete close obligation, then invoke Gremlin's private checked publisher exactly once. Registered completion owns a mandatory log, logs close failure externally and removes the log-level override even on failure; close failure alone does not change its exit or publication. Direct completion owns an optional log and the worker accounting result. Direct close failure forces exit 1 and records a diagnostic only if accounting succeeded. The typed finish outcome keeps publication failure separate, preserving direct accounting/close/publication precedence and exact registry publication errors. Stop establishes an extra accounting cut only after worker/admitted-producer and background-command joins. Pre-transfer setup failures use `publish_setup_failure`, not normal execution finalization.

Public `Gremlin::run(self, resume_from)` consumes the worker and rejects transferred authority as an internal invariant before any direct setup or writes. It returns a `DirectRunResult` for every normal return, including failures. Borrow `outcome()` to inspect the original typed result or consume `into_outcome()` to take it. Async `content()` reads the same exact backing at call time, not a frozen snapshot. The result retains only its private exact backing, owned workdir, scratchpad and cached temporary scripts for its lifetime: no worker, definition, config, collector, log or registration. Dropping or consuming it releases temporary resources without explicit cleanup. It cannot write or become a worker again, and persisted exit fields never determine its outcome.

Preparation or root-cursor completion errors bypass the common worker cut in both drivers. Direct cleanup drains and closes started resources and returns the original error, chaining any close failure, without publishing. Registered lifecycle records the error, maps it to exit 1, runs its final accounting barrier, and hands completion back for the registry winner to attempt terminal publication. Dropping a pending future never requests successful publication. Gremlin records errors; the registry owns diagnostic terminal events.

The private terminal publisher uses the exact retained backing and validates that the checkpoint's string ID matches its owning run. Conditional full checkpoint replacement guards the original `attempt`, `status`, `exit_code`, `ended_at` and `active_invocations`, including missing versus null. Only explicit version conflicts trigger fresh reads and merges of unrelated sibling edits; guarded-field changes fail. Marker absence is checked before each write; only `Applied` permits marker-last completion-slot publication, requiring `true`. Errors never retry, including read/decode errors, uncertain write durability and marker failures or `false` collisions. These separate writes are not atomic: terminal fields, even `exit_code = 0`, can remain committed without a marker. `StateStore` provides backend primitives only, not lifecycle policy.

Direct callers receive publication errors. On terminal-publication failure, the registry produces a failed receipt, stopped watch state and a single failure event, not success or a guaranteed persisted failure rewrite. Clients check the marker, read once, and trust it; never add sleeps, retries or length checks. Incomplete data behind a marker is a writer-side ordering bug; add a case to `finished_marker_is_last_write`.

The registry is URI-based (`artifact://scope/key`). `Gremlin::skip_guard_exists`
in `gremlin/runtime.rs` tries the loop-expanded key first and only on lookup
failure tries prepending `artifact://`, because pipelines spell guards/stop
conditions either way. Successful `data_uri(key)` resolution
is the single-key registration check: an effective binding counts regardless of
its string value or whether a referenced file exists. Checkout admission alone
never counts as registration: its reader resolves only actual local bindings.

`ArtifactReader::bound_regular_files` always observes metadata once, even for an
empty request, merges once and passes only selected requested bindings plus the
original ordered slice (including repetitions) to the paired access. Storage reads
a strict base on all backings. Ordinary disk then tolerates checkpoint failures,
retaining raw base I/O errors; pinned disk requires a strict checkpoint and boxes
`StateError`. Memory strictly reads the base first and then the optional checkpoint
under the same data guard; only genuine checkpoint absence supplies an empty map.
Disk retains
the requested-key local classification and pinned regular-file pass before external
metadata. Missing/nonregular files contribute nothing; other errors fail the batch.
Metadata follows symlinks where allowed, never reads payloads or probes unrequested
bindings. Memory excludes binary-prefix values without decoding or probing them.
This is a retained-backing read, not a checkout operation.

`GremlinView::missing_artifacts` awaits that single batch on its retained backing
and subtracts the present set from the original request, preserving order and
repetitions. It knows no paths and performs no wire validation or deduplication;
those belong to the query handler. Reads are current, not cached snapshots.
Invocation-scoped queries remain separate from checkout admission and use the
run registry's invocation scope lookup.

The walker (`gremlins-landscape`) builds the outline; the `Landscape` tool
handler (`clients/tools/handlers/landscape.rs`) serves it on demand. Agent stages
no longer inject a landscape block into the system prompt, so run-loop code in `run.rs`
only uses the stage's `landscape` flag to decide whether the tool is offered.

### Supervisor

The supervisor owns the accept loop and a shared `RunRegistry`. Each live
run is a `RunHandle` (cancel token, task, abort flag, `RunState` watch,
interactive handle, and exclusive `TerminalOwner`).
`RunRegistry::claim_inactive_run(id)` on the owning `Arc` grants an exact-ID
`InactiveRunClaim` after excluding live membership under the ID mutex. The registry
alone constructs this non-cloneable token, retaining its issuing registry privately.
Raw ID locks cannot authorize reconstruction. Control stop uses
`RunRegistry::stop_for_control`, which uses busy-aware admission to one exact-ID
gate before live removal. A child workspace busy error returns immediately through
`error_response`, without removal, persisted edits, dispatch or notification.
Session/global chat relinquishment and turn draining still precede `handle_stop`,
outside the gate. An admitted removed run follows the existing terminal-owner
cleanup path. Only failed removal proves inactivity: the registry binds that
same gate and issuing Arc into an `InactiveRunClaim` and synchronously lends it to
`Gremlin::stop_orphan_claimed`. No second lookup or gate acquisition intervenes.
The registry-owned live stop task completes reaping and success notification
before delivering its result, even if the wire caller disappears. The opaque
result retains the original gate through response construction and exposes only
a borrowed outcome.

Persisted stop constructs no worker. Gremlin requests only an editable checkpoint
through private discovery using the same inactive claim identity, observes raw
state forgivingly, and accepts literal `done`/`stopped` only with a matching string
ID, without acquiring a writer lock. Otherwise storage acquires continuous writer
protection and strictly rereads the existing image; Gremlin validates identity,
changes only `status` and `ended_at` on that latest object, and consumes the edit.
Gremlin owns ordinary selection; storage owns exclusion and exact-byte atomic
installation, without a durability promise, recovery or initialization. No marker, replay, reap or live
notification belongs to persisted stop; control only translates its typed result.
`Gremlin::open_claimed(&claim)` owns lazy writable reconstruction; read-only views
and fresh creation remain separate. Callers keep the worker inside the claim's
operation, including recovery reloads under the same claim. Snapshot, removal,
artifact publication and resume retain authority through publication, teardown
notification or awaited registration. Claimed purge alone selects through
`state::open_candidates`: Gremlin confirms an unambiguous, nonempty string `id`
matching the claim in each raw checkpoint, then requests a consuming handoff.
Disk revalidates the original observation before reading its base once through the
retained pin; absent, unreadable or malformed base is empty only for this opening.
Gremlin merges that base with the already accepted raw object once and immediately
finishes the paired opaque root capture. Only effective values contribute identity
evidence, never removed or superseded base paths. Storage captures even an empty
map, revalidates the original physical and checkpoint evidence again, and installs
the pin on that same backing. Memory validates selected identity and checkpoint
under its existing locks and returns the ready store without artificial capture.
Either handoff failure aborts rather than selecting another candidate. Identity
evidence is not a payload snapshot: later binding and payload lookups remain live
under the pin. It reconstructs from the untouched accepted object without another
selection or lossy history materialization. Definition revision and cleanup inputs are read
through the handed-off pinned store; unsafe archive or script ancestry reads warn
and suppress commands, without initializing the runtime. Ordinary claimed opens
retain their existing selection and history reads.

Teardown marks `closed` first, runs best-effort cleanup commands with scripts and
checkout alive, then removes workspace and persistent scratchpad. Purge finally
requests fresh `StateStore::deletion_candidates` from the retained backing and
independently confirms each checkpoint before consuming conditional removal.
Storage owns physical identities and no-follow descriptor traversal; Gremlin owns
identity policy. Ambiguous, linked, stale, foreign, or unreadable entries remain,
with daemon warnings; one failure does not hide other confirmed attempts.
Non-purge cleanup never enumerates deletion candidates. The inactive claim stays
held through teardown and the single `RunRemoved` notification; rejected selection
produces no teardown or removal event.

Parallel callers hold it through preparation
and `launch_claimed_child(claim, gremlin)` registration, or through completed-child
publication when no launch is needed. Launch consumes the claim and checks both
the Gremlin identity and issuing registry. Claim acquisition is a cancellable
wait; parallel callers must keep it responsive to parent cancellation. Standalone
parallel groups use the same registry for claiming and launching, including nested
children. Registration transfers exclusion to live membership; release the claim
before waiting for child completion.
Pipeline launch acquires the run-map write lock before any `launch_common`
effects. Under that single guard it synchronously activates persisted policy,
sets up channels and the lossless run-prefix subscription, transfers terminal
authority, spawns the go-gated task, inserts membership and installs the optional
first-launch receipt. There is no await after acquiring the lock in this launch
path. Unlock, emit `RunStarted`, release the child claim (if any), then send go.
Do not split setup, spawn, insertion or receipt installation across lock scopes.

`handle_run_finished` acquires the map write lock and removes the winning entry,
then retains that same continuous lock through owner finish and launch-receipt
resolution. It releases the lock before publishing terminal `RunState` and the
terminal bus event; observers cannot see an inactive gap before persistence.
Terminal-publication failure yields a failed receipt, stopped watch state and
one failure event. Direct `stop_run` and retirement snapshot the registration's
fresh `aborted` Arc under a short map read before waiting for the ID gate.
Child stop/reap instead retains a launch-bound `ChildStop` issued at insertion,
carrying that exact `aborted` Arc identity, separate from observation-only
`LaunchResult`; it must not rediscover authority by ID at cleanup time. After
waiting for the gate, removal requires `Arc::ptr_eq` under one map write.
Cancel tokens may change within a registration; neither they nor the aborted
boolean value identify it. Initial direct absence and stale child capabilities
are no-ops; disappearance or replacement never permits stopping a successor or
inspecting disk.
Control alone targets the ID after waiting for resume, using its original gate
without a snapshot or reacquisition; only its failed removal permits orphan stop.

Winning removal registers one unit of private in-flight work under the map write
lock. With no subsequent await, it releases the map, marks aborted, cancels the
installed token, aborts the executor and transfers the handle, exact gate and
registry lifetime to a registry-owned Tokio task. That task joins the executor
(recording non-cancellation join errors), admitted producers and background
commands, flushes accounting, reads the current recorded model and consumes
`finish(1)` once. It sends watch `stopped`, then resolves the first-launch receipt
from publication (`Stopped` or `Failure`). Failure uses
`terminal_publication_failure` exactly once for the diagnostic and correlated
failure event. Closed receivers never suppress later effects. Writer drain, log
close and marker-last publication remain inside `TerminalOwner`.

Plain `stop_run` returns `Option<StoppedRun>` without reap or success event.
Launch-bound `ChildStop` cleanup reaps once on either winning live publication outcome. Control and live
retirement reap once on either outcome and emit one correlated `RunStopped` only
for `Published`. The task performs these fixed effects before answer delivery,
using the captured model verbatim, including empty; lifecycle owns parsing and
the empty skip. No live outcome reopens backing by ID. Direct, child and retirement
gates are released by the task; control alone transfers its original gate with
the opaque outcome through response construction. Dropping a pre-removal wait
leaves no queued request; dropping a winning waiter abandons only answer delivery.
Cleanup task failure must surface to a waiting caller, not become absence.

Session retains retirement order, previous-retirement/turn waits and parked workers
until all retirements settle, delegating valid IDs to supervisor-only
`stop_for_retirement`. Only initial absence allows the registry's best-effort
recorded-model `GremlinView::from` reap: acquire the ID gate, recheck absence,
skip new membership, release the map before inspection and retain the gate through
reap. Missing/unreadable state is skipped, with no mutation or success event;
lost identity, publication failure and empty live model never trigger fallback.

Daemon idle means zero connections, an empty map and zero in-flight stops observed
together under the map read lock, in `is_idle` and both `check_idle` paths.
The private stop lifetime guard releases its count once after effects, including
on unwind or lost delivery, and independently rechecks idle. Preserve contended
retry, repeat notifications and accept-loop rechecks; work is not membership.

Never await the ID mutex while holding the map, join stop work under the map, or
wait for another ID under a stop gate. Session/global relinquishment and turn
waits precede `handle_stop`; replacement/teardown waits stay outside the session
loop and ID gate. Guarded parking and token restoration remain unchanged.
Lost-worker self-stop releases admitted producers before stopping and signals
turn-done afterward; live cleanup never awaits turn-done. Both parallel cleanup
`join_all` paths still await child stops, but each already-taken child's task
survives parent abort. Abort/join the executor, not inline child-stop futures or
child-result transport.

Parallel scheduling assigns a unique ticket to every launch, even when child IDs
are reused. Track running entries and retire completions by launch ticket, not
ID, so stale completion cannot remove a successor's `ChildStop`. Cancellation
and both cleanup paths use the retained launch-bound capabilities, never ID-only
stop lookups.

`LaunchResult` is observation-only and keeps its watch and result transport private. `current_status()`
returns a cloned live observation; consuming `wait()` joins terminal status and
optional `ChildResult` delivery. The result is not a writable worker: it exposes
stored-exit assessment, terminal cursor observation, a single-child join operation
and consuming guarded cleanup, never a workspace path or backing state.
Parallel scheduling combines supervisor status with assessment; stored exit zero
alone does not establish supervisor success. Launch issues a fresh workspace
generation under the original inactive claim after issuer/worker checks and
transports its opaque ticket with the child sender, before execution. Recovered
completed and terminal workers issue a fresh ticket under their preparation claim
before publication or release. `into_child_result(ticket)` verifies the worker ID
and privately binds the ticket alongside teardown. Delivery never re-mints it;
top-level runs produce no child result. Parent-owned
`Gremlin::publish_child_outputs` keeps publication behind the worker boundary.

Parallel retains group policy, eligibility and iteration order. Configured joins
are best-effort for all retained nonempty workspaces, including failed children,
and still run on group failure. `ChildResult::join` obtains a fresh workspace
lease before command setup or opening the parent's join log. A stale result warns
with group and child labels and skips only that join, without changing the group
outcome. The lease spans the complete inline command future, stream close and
capture destruction. No lease spans execution, output publication, sibling waits,
the next child's operation or group finalization. Only successful durable
`finalize_parallel_group` permits consuming cleanup, which obtains a new lease
even after a successful join or when no join was configured. Stale cleanup skips
every teardown effect: no closed marker, log, hook, workspace or scratchpad
mutation. Current cleanup retains exclusion through ordered teardown and resource
disposal. Group or finalization failure never starts cleanup. Temporary workspace
and saved-script owners remain alive through use and drop normally on skipped or
cancelled results; persistent cleanup is never a Drop effect.

The registry owns the private generation slot in each existing exact-ID gate.
Tickets pin their issuing registry and original gate; each attempted use checks
pointer identity and live absence under that gate before granting an opaque
scoped lease, not an inactive claim. Submitted storage work retains only an erased
lock hold through `storage_work_scope`; maps and synchronous slot locks never span
commands. Only a validated, inactive ticket lease marks its gate busy, before any
join or cleanup effect; the signal clears under exclusion after the protected
future and captures drop, including cancellation or an unused lease. Outstanding
submitted storage work continues to retain normal exclusion afterward. Snapshot,
control stop, resume (ordinary or stage), removal (including purge) and artifact
put use registry-private busy-aware admission: any caller targeting that child,
not just its hook, can receive `gremlin {id} is busy with child workspace commands`.
Already queued daemon requests also reject an overlapping authorized operation,
without later execution. Ordinary internal claims and waiters still queue on the
same gate. Execution, sibling waits and the interval between join and cleanup do
not signal busy; stale tickets do not signal. These are same-registry guarantees,
not cross-process coordination.
An independent resume retires old workspace authority immediately before ordinary
publication or entering claimed rewind publication, after validation and planning.
It remains revoked on failure, cancellation and after the new execution finishes.
Fork retires after ID/model validation before workspace creation or destination
staging; restored relaunch retires after cursor eligibility before model edits or
runtime preparation, including reused attempts. Authorized removal retires after
open; daemon pipeline creation retires only after winning entry creation; fresh
chat retires after authorization and ID validation before initialization. Plain
claims, views, rejected requests/candidates, disk collisions, chat redrive, stop
and terminal notification do not rotate authority. Exact-registration `ChildStop`
authorizes stopping that launch, never joining or deleting its terminal workspace.

Gremlin's resume owner validates each recorded child ID and selects its backing
once through private required discovery, with state owning physical observations,
registration resolution and exact consuming handoff.
It reads checked planning state and bindings once each from that backing, then
passes only owned images to structural rewind for recursion and retention. Only
the completed cursor, retained keys and source snapshot leave this operation;
planning failures propagate without recovery, writes, retries or fallback.
Historical source snapshots contain only captured bindings and array history,
with unique selected keys exactly matching the bindings and no source location.
Gremlin's resume owner parses opaque validated rewind seeds before scheduling;
parallel carries them without interpreting source bindings or history. Dispatch
imports saved values alone and never resolves the historical source again. Child
seeding checks the borrowed child claim before any backing access and forks the
new child's attempt, never the pinned historical source. Setup failure returns
exactly one worker: the predecessor before successful successor selection,
the successor afterward (including import failures). Parallel publishes exit 1
on that worker and awaits cleanup before returning the combined diagnostics;
it records parent branch admission only after successful seeding. The child claim
remains held through preparation and registration, including successor handoff.
Nonhistorical child seeding retains an executor-private checkout across promotion.
Gremlin iterates its registered keys and asks `Checkout::localized_file` for each
actual local binding before any edits; the path carries no workspace ownership.
It refuses an already-bound successor key before writing that key, then awaits
Gremlin's file publication operation on the same successor's borrowed backing,
with the localized file unchanged. Gremlin's resume owner
owns retained-input copies and historical key publication order. The checkout
stays alive through the last copy, preserving binary bytes and permissions without
store-to-store access, aliases or prefixes. Import stops at the first error with
no rollback or retry. For each historical key, Gremlin parses the URI and passes
its captured binding unchanged to Gremlin's captured publication operation on
the same promoted successor. Storage's placement helper alone interprets the value:
absolute files use direct copy with permissions preserved; exact binary inline
bindings are strictly decoded before byte placement. Gremlin then performs one
protected registration. Other forms fail without a destination
write. Neither owner reopens the source or follows payload contents as a binding;
an import failure returns the promoted successor.
Join commands include failed children with workspaces; cleanup follows the
durable group-finalized cursor commit, never a failed group.

The lock protocol serializes daemon startup: parent CLI acquires
`executor.lock`, dups the fd, and spawns `gremlins serve <fd>`; the child
reconstructs the lock from the inherited fd (`crate::executor::socket`).

### Live-only watch and operational logs

- Passive `watch` displays only live bus events. Delivery is lag-tolerant with
  explicit `lagged` records and never backpressures producers.
- Operational `log` follow reads only through `GremlinView::open_log()` and stops
  through `GremlinView::is_finished()`. Its byte follower has no bus subscription.
  The run-owned `RunLog` consumes nonusage bus display events; session sockets
  explicitly exclude `LogLine` without changing bus classification. Watch does
  not load prior output or fall back to persisted tails.

`RunLog` lazily opens the run log stream on the first nonempty batch and is its
sole owner. It batches queued appends and nonusage display records. Display-only
batches flush for readers; batches with durable appends sync once before all
append callers receive the batch result. Usage bus events are skipped to avoid
duplicate persistence.

Batch errors are nonsticky: drop the writer and retry opening on the next
nonempty batch, without replaying failed bytes. Warn once until a successful
nonempty batch resets warning suppression. Failed durable callers receive their
batch error; close reports final stream close errors, not prior batch failures.

`AccountingCollector` owns the lazy `NativeJournal`, not `RunLog`. It validates
and prepares usage, durably appends accepted records, projects usage, and emits
committed totals. Flush drains queued usage and checkpoints the journal. Only
collector accounting failures are sticky at later barriers: every failed barrier shares the same first `Arc<AccountingError>`, even after repair. A failure discards
the cached journal so later work reloads persisted state. Accounting's journal and
projection modules own validation, request deduplication, complete-line replay,
revision and counter/path rules. Accounting reads a fresh checkpoint on the blocking pool, preserves unrelated fields, edits only token usage and revision, and submits opaque checkpoint/rows companions in that order before state. Only explicit version conflicts retry with original raw id, attempt, token usage and revision guards and the same prepared projection. Errors never retry. Storage compares under its writer lock before any cleanup, then durably replaces each companion and state last; errors may leave a completed prefix without rollback. Omitted journal checkpoint companions retain their bytes while owned orphan temps are still cleaned after version acceptance. Immutable ledger reads and writable startup
recovery share that journal implementation; only startup recovery repairs
projections, after stale invocation cleanup and before runtime initialization.

Close is clone-safe: it stops new append admission, processes admitted appends,
unsubscribes, drains queued display events, closes the stream, and joins worker
completion. All close callers await the same result. Shutdown and finished-marker
ordering are unchanged; never detach this worker from terminal cleanup.

An unterminated existing tail is preserved. Before appending new records,
`RunLog` writes `!\n` to invalidate that tail. The seal shares the batch's
flush or sync, with no separate sync. Appending only a newline could commit
valid but previously unterminated JSON and incorrectly charge recovered usage.

## Key invariants

- **`state.json` is rename-atomic and flock-guarded.** Never write it
  directly from run-loop code; use the owning Gremlin operation or `StateStore` for independently owned storage.
- **Bail classes are byte-stable.** `reviewer_requested_changes`,
  `security`, `secrets`, `other` are persisted and read cross-process.
  See top-level `AGENTS.md`.
- **Stage names in `state.json` are pipeline-owned.** The harness must not
  invent or rename them.
- **Framework keys are runtime-injected.** `cwd` and `base_ref` (and other
  `FRAMEWORK_KEYS`) are stripped from user options before substitution.
  See `stage_spec/constants.rs`.
- **Attempts namespace artifacts.** `run.rs` appends a per-stage attempt
  to `loop_iter` so retries get distinct artifact namespaces; it is
  restored immediately after the stage so the next stage sees the base
  value.
- **Done markers are resume-stable.** `parallel.rs` strips the per-stage
  attempt suffix from `loop_iter` before computing the group scope, so
  completed children are recognized after resume.
- **Environment rules.** `resolve_env` seeds the `GREMLIN*` system variables
  for the run ID, project root and workdir before sourcing `bootstrap.env`,
  then re-asserts them on top — bootstrap can shape the environment but cannot
  redirect harness paths. Definition authors should use declared artifact
  bindings for file exchange and the worktree for disposable installs.
- **Bootstrap/exec failures must not crash the daemon.** They surface as
  `RunError::BootstrapFailed` / `RunError::StageFailed`, recorded via
  Gremlin's private stage-error record policy; terminal-state publication is attempted and its failures
  must surface too.
- **Worker and terminal cuts are distinct.** Preparation failures and failures to
  mark the root cursor complete bypass the common worker cut in both drivers.
  Direct cleanup drains and closes started resources and returns the original
  error, chaining any close failure, without publishing. Registered lifecycle
  records the error, maps it to exit 1, runs its final accounting barrier, and
  hands completion back for the registry winner to attempt terminal publication.
  Otherwise the private execution body cuts accounting, emits the finished event,
  reaps clients and emits final usage only if accounting succeeded. Registered
  runs leave the terminal tail to their transferred owner; direct runs consume
  the worker into the same owner and retain only read resources in their result.
  Stop joins producers before its extra accounting cut. Terminal publication is
  checked and fallible; cleanup alone is not proof of persisted completion.

## Where to look for…

| You want to … | Look at |
|---|---|
| Change the run loop / stage sequencing | `run.rs::Gremlin::run`, `run_stage_scoped`, `run_sequence` |
| Change model selection / client preparation | `gremlin/primitives.rs::Gremlin::{resolve_model_spec, resolve_client}`; `model_resolution.rs::Gremlin::resolve_agent_client` retains preparation and displays the resolved client |
| Add or change storage/registry behavior | `state/contracts.rs::StateStore` trait + `state/filesystem.rs`, `state/artifacts.rs` |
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

`RunError` (in `mod.rs`) is deliberately coarse and mirrors the outcomes
the Python executor distinguished:

- `Bail` — the definition asked to bail; operator-facing reason.
- `BootstrapFailed` — a bootstrap command exited non-zero.
- `StageFailed` — a stage failed, named for the operator; post-client accounting failures retain a boxed `AccountingError` source, while ordinary stage failures have no source.
- `Accounting` — accounting's typed request conflict, transparent storage/shared causes, direct JSON error or plain diagnostic. Accounting alone owns request identity; storage retains physical `StateError` causes, including shared RunLog failures.
- `Git`, `Message`, `Io`, `Client`, `State` — independent lower-layer errors passed through unchanged.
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
