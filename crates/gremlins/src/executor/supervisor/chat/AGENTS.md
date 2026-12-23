# chat/ — TUI chat turn lifecycle

The chat sub-module handles the full lifecycle of TUI chat turns: request
handling, gremlin creation/reuse, turn execution, cancellation, and cleanup.
Each session's chat gremlin is driven by one persistent task that consumes a
bounded(1) prompt queue.

## File map

| File | Role |
|---|---|
| `mod.rs` | Chat request handling and gremlin lifecycle: `handle_chat` (the op handler), gremlin reservation/reuse (`reusable_chat_gremlin_id`, `spawn_fresh_chat_gremlin`), and env resolution (`base_process_env`, `resolve_chat_env`). |
| `turn.rs` | Chat turn execution: the persistent `chat_gremlin_task` / `run_turn` loop, the shared `TurnRunner` terminal-path helper, and `handle_cancel_chat`. |
| `../chat_handle.rs` | State-layer-neutral type shared by the session task and the turn loop: `ChatGremlinHandle` (prompt channel + persistent cancel token + finished flag). |

## Architecture

### Persistent task model

A session's chat gremlin is owned by a single long-lived task
(`turn::spawn_chat_gremlin` → `chat_gremlin_task`). The session stores a
`ChatGremlinHandle { id, prompt_tx, cancel, finished }` in its task-owned
`session_task.rs::SessionState`, accessed through `SessionTaskHandle`:

- Untargeted `handle_chat` accepts a new prompt only while the session is idle,
  then builds a `PromptMsg` (raw text, repo context, model, system prompt,
  project root, env, requested + discovered skills, and caller turn token) and
  sends it onto the handle's bounded(1) `prompt_tx`. Busy sessions reject new
  prompts; this queue is not a correction or execution-input handle.
- Targeted `chat` uses `SessionTaskHandle::bind_input` in `../session_task.rs`,
  which owns session authorization, exact inbox resolution, and session-tracked
  controller claims. It shares the canonical supervisor claim with global
  `session_task::bind_global` and session `input`. It cannot bypass a held
  controller claim or fall back to a fresh prompt. Its nonce is an input
  freshness check, not an attachment lease or display capability.
- `chat_gremlin_task` loops one `PromptMsg` at a time (racing the persistent
  cancel token). It takes the session's parked gremlin without a parking lease;
  returning it uses session-owned guarded parking, which rejects stale or retired
  ownership.

### Turn lifecycle

1. `handle_chat` resolves the model and discovers skills, then resolves reuse,
   existing-worker redrive or fresh launch. Fresh launch asks the actor to select
   a non-cloneable attempt for its retained opaque reservation. Only genuine
   absence allocates a new reservation, which the actor must bind as an
   unadvertised pending attempt before initialization. Lost mailbox, rejection or
   revoked authority returns `session closed`, never another allocation in this
   request. Allocator and constructor errors pass verbatim through `error_response`.
   The issuing registry takes the exact inactive gate with `claim_chat_attempt`;
   after waiting, the same attempt must remain authorized. `Gremlin::init_chat`
   consumes that chat-specific claim and rechecks authorization immediately before
   synchronous initialization. It writes initial progress and persistent checkpoint
   before runtime snapshot, model-client validation and scratchpad preparation,
   without a worktree or definition snapshot. Late failure retains checkpoint and
   advertised ID for a new unique attempt; an unadvertised failure grants no retry
   entitlement. No failure rolls back bytes or publishes an orphan.
   Success returns opaque `PreparedChat`, inseparably pairing worker and original
   gate. Chat preserves its post-construction closure check and passes the pair
   intact through `spawn_chat_gremlin` to the actor's one fresh-only commit.
2. `handle_chat` queues a `PromptMsg`. The task takes the parked worker and waits
   for wake release if applicable. Registry admission then atomically checks live
   membership and cancel-token identity, granting a producer lifetime spanning
   setup through cleanup, not just stage execution. The task conditionally installs
   `CurrentTurn` with a fresh per-turn child `CancelToken`; installation requires
   eligible session ownership and a vacant turn slot. It runs one
   `next_stage` → `run_chat_stage` loop. The stage invocation binds the caller
   token, stage name and fresh execution ID.
3. On completion, cancellation, or error, `TurnRunner` owns the terminal path:
   guarded parking, conditional restoration of the matching run-map token and
   clearing of the matching `current_turn`, `done`, and the terminal bus event
   (`done` / `ended` / `error`). Retain admitted lifetimes through cleanup.
   Lost-worker cleanup releases all lifetimes before self-stop to avoid waiting
   on itself. Request sockets carry acknowledgments, not cleanup authority.

### Fresh publication and driver handoff

Chat owns the bounded prompt channel, persistent token, finished flag and driver.
Its commit sends `PreparedChat` and the proposed persistent handle together. The
actor matches exact pending attempt identity, current advertisement when present,
eligible open/non-retiring session, handle ID and parked-slot vacancy. Only the
actor's witness can invoke registry fresh registration. The registry validates
issuer, claim, worker ID and map vacancy before any live setup or event, then
clears stale invocations and uses the handle's exact token. Setup, insertion, one
correlated chat `RunStarted` and membership-guard downgrade have no intervening
await. Its opaque lease retains membership and the original gate through
synchronous parking, ownership installation where needed, reservation/attempt
consumption and matching handle storage. No separate add or handle-set follows.
The lease and gate release before any further wait; ordinary reinsertion cannot
consume fresh authority. Rejection or undelivered submission drops the preparation
without live setup or bare-ID cleanup.

A chat-owned handoff task keeps commit decision delivery and accepted-driver
startup together after submission, even if the wire requester disappears. Exactly
one driver starts on acceptance and none on rejection. Before submission, dropping
launch work drops its authority. The actor does not await that task and never
acquires the ID gate; no mailbox wait holds the run map. The original gate covers
construction through commit or rejection, not turns or driver completion.

The actor retains the advertised reservation across setup failure. Matching removal,
retirement or session loss revokes pending authority by dropping its private weak
liveness peer, including for queued attempts. Attempt identity, not ID string
comparison, prevents stale replies from clearing newer selections. Marking closed
prevents parking without itself discarding the advertisement. Global and
cross-session stops revoke at the owner before gated `handle_stop`, so a pending
launch cannot rewrite a checkpoint after stop or republish stopped ownership.

### Chat gremlin reuse

To avoid paying definition-load and client-setup costs on every TUI message,
the gremlin is parked in the session between turns. Reuse conditions:
- The parked gremlin's id matches the handle's id.
- The handle's task is still alive (`!is_finished()`).

A stale handle can redrive only a parked existing live registration without
active producers. `redrive_chat_gremlin` preserves backing, accounting and log,
clears stale invocations and swaps the persistent token, returning a redriven worker
with private pinning identity and a separate non-cloneable cleanup ticket. The
actor consumes the redriven worker to pin its identity and atomically returns worker
and handle under existing ownership; it never receives stop authority, adds ownership
or takes a fresh claim. The chat-owned handoff retains the sole exact-registration
cleanup ticket outside the mailbox. Acceptance drops it without stopping. On
rejection or mailbox loss, the handoff consumes it to await plain stop effects
independently of the requester, never looking up the ID again. A stale redrive cannot
restore a removed handle or stop a successor. Other callers use ordinary guarded
reinsertion; stale-handle cleanup is clear-only, not an unconditional setter.

The per-turn model is rebuilt from the `PromptMsg` each turn, so a `/model`
change takes effect on the next turn without recreating the gremlin.

### Model labels and manual compaction

The session actor chooses the parked key first, then the current-turn ID.
Gremlin interprets the parked worker's fresh recorded model label and lazily
consults registered status by that exact key only when the label is empty or no
worker is parked. The supervisor receives no backing metadata for this choice.
Manual compaction keeps eligibility and interrupted checks in the op handler;
Gremlin reconstructs, accounts, compacts and persists on the worker. Every
ordinary result returns through one awaited guarded reinsertion before response
formatting. No-ops and failures before persistence leave conversation history unchanged. Persistence replaces turn 1 before clearing later turns. If cleanup fails, `/compact` returns an error without rolling back the replacement.

### Cancellation

Two cancel tokens govern a chat gremlin:

- A **persistent** token (`ChatGremlinHandle::cancel`) stops the task for good.
  `handle_cancel_chat` in `"permanent"` mode cancels both the in-flight child
  token and the persistent one, so the current turn aborts rather than drains;
  the loop exits and later prompt sends fail, which `handle_chat` detects.
  `ChatGremlinHandle::finished` (an `AtomicBool` set by the task on exit) is the
  authoritative liveness signal.
- A per-turn **child** token is installed on the run map for each turn (and held
  by `CurrentTurn`). Soft/hard cancel modes cancel that child token, which the
  turn's event loop races; soft marks `ChatDefinition::interrupted` and preserves
  the per-turn artifact, hard clears both. Execution teardown revokes input;
  terminal display remains on the event bus.

Stop wakes/cancels admitted work before waiting on the lifetime barrier, including
work still in setup or terminal cleanup; waiting first can deadlock.

### Background Bash commands

`Gremlin::init_chat` installs a shared optional `BackgroundCommands` table.
A Bash command reaching its foreground timeout can transfer its
`RunningCommand` to this table. The persistent pump and `bash://<id>` stream
survive normal turns and soft/hard turn cancellation; background bytes remain
readable through Read/Grep, without streaming tool lines into the old turn.
Headless and nested Task runtimes have no table. Model schemas expose the
optional boolean `run_in_background` only when background ownership is available.

The owning session can inspect/control the table via the session-only
`background` op: `action: "list"` returns `commands` rows (`id`, `command`,
`state`, numeric `duration_secs`); `"output"` and `"stop"` require a full ID or
unique prefix, not a URI, and return `output` or `message`. States are `running`,
`exit N`, `killed`, and `stopped`; duration is elapsed while running and fixed
at completion. Request-supplied run IDs cannot select another chat's table.

The table emits run-level, turnless `BackgroundStarted`/`BackgroundExited`
events, including final state/duration on exit, without waking the model.
TUI `/bg`, `/bg <id>`, and `/bg stop <id>` always address session chat.
Its running count is reconciled from authoritative lists at startup, on lifecycle
events, and after clear/replacement; clear resets the count,
and stale replies/retired-run events are ignored. None of this changes turn
ownership or enables background commands outside session chat.

Before each operator prompt, `run_turn` prepends running and newly finished command
notices. An explicit `chat` request with literal `wake: true` rejects any `text`,
`target`, or `nonce` field, including empty or null values. `handle_chat` queues
an optional decision oneshot (present only for wakes) with the normal per-turn inputs; no socket
writer enters the prompt queue. Notice receipts are reserved only inside
`run_turn`. Without a completion receipt, `run_turn` re-parks the gremlin before
sending `Empty`, without creating a turn or publishing events. `handle_chat`
owns exactly one request-scoped reply: `{"type":"ok","started":false}` for
`Empty`, or the usual enqueue acknowledgment for `Admitted`. Admission carries a
release oneshot: the driver waits until the handler attempts its acknowledgment
before producing turn events. Dropping the handler or release sender also releases
this wait; admitted execution proceeds independently of client liveness. No decision
sender is retained while waiting. Dropped undecided wakes receive a handler-owned
request error; missing gremlins still emit a correlated Error, and queued prompts
drained on shutdown still publish a terminal event. A successful wake uses
the normal repository-context/skills preamble plus command notices, without a
separator or synthetic operator text. `TurnRunner` owns receipt delivery and
restoration once a turn proceeds.

The TUI coalesces current-chat completion events (except `stopped`) into one wake
due flag and submits a wake when session chat is idle. Interrupts hold automatic
wakes until an explicit operator prompt; `/clear` drops both due and held state.
Wakes preserve composer text and history. A `started: false` reply removes only
the matching tentative turn and its `background commands finished` label, leaving
earlier transcript and drafts intact. The daemon never starts a model turn from
completion events alone.
Discarding/replacing chat or closing the session stops commands through registry
cleanup: unwind active producers, signal all groups, join pumps, flush accounting,
drain store writers, close the run log, then write terminal state/finished marker.

### Env resolution

`resolve_chat_env` prefers the TUI-supplied `env` object from the request.
If absent, it falls back to `BASE_PROCESS_ENV` — a snapshot of the daemon
process environment captured once at startup.

## Key invariants

- **A gremlin has one owner.** `run_turn` holds the worker outside the session;
  `TurnRunner` returns it only through guarded parking. Only the session actor
  acquires a separate live-membership lease during reinsert, holding it through
  the synchronous commit that checks eligible ownership, worker identity and
  parked-slot vacancy. It drops the lease before replying and never awaits with
  it held.
- **`TurnRunner` owns the terminal path.** Every admitted exit retains shared
  lifetime protection through setup and cleanup. A no-receipt wake uses guarded
  parking before installing turn state and reports `Empty`, without a terminal event.
  Registry token restoration and session turn clearing must match the installed
  token identity; turn installation instead checks eligible ownership and vacancy.
- **The persistent task is the only driver.** The gremlin is never driven
  outside `chat_gremlin_task`; untargeted `handle_chat` only queues idle prompts,
  while targeted corrections go through exact execution input.
- **Cancel is token-driven.** The active turn's token interrupts model streams,
  tool batches, and execution-input waits. Dropping an input connection only
  releases its controller claim; it neither resumes nor cancels the chat turn.

## Where to look for…

| You want to … | Look at |
|---|---|
| Change the turn loop | `turn.rs::run_turn` + `ChatGremlinHandle` / `PromptMsg` |
| Change the persistent task | `turn.rs::chat_gremlin_task` |
| Change the handle/queue types | `../chat_handle.rs` |
| Change cancellation behavior | `turn.rs::handle_cancel_chat`; `TurnRunner` cancel/terminal methods |
| Change gremlin reuse policy | `mod.rs::reusable_chat_gremlin_id`, `spawn_fresh_chat_gremlin` |
| Change env resolution | `mod.rs::resolve_chat_env` |
| Handle a new terminal path | add a method to `turn.rs::TurnRunner` |
