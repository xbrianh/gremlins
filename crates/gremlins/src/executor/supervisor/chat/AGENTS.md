# chat/ — TUI chat turn lifecycle

The chat sub-module handles the full lifecycle of TUI chat turns: request
handling, gremlin creation/reuse, turn execution, cancellation, and cleanup.
Each session's chat gremlin is driven by one persistent task that consumes a
bounded(1) prompt queue.

## File map

| File | Role |
|---|---|
| `mod.rs` | Chat request handling and gremlin lifecycle: `handle_chat` (the op handler), chat ID reuse (`reusable_chat_gremlin_id`, `spawn_fresh_chat_gremlin`), and env resolution (`base_process_env`, `resolve_chat_env`). |
| `turn.rs` | Chat turn execution: the persistent `chat_gremlin_task` / `run_turn` loop and `handle_cancel_chat`. |
| `turn_runner.rs` | `TurnRunner`: shared terminal-path handling and cleanup. |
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
  cancel token). It takes the session's parked gremlin without a live-membership guard;
  returning it uses session-owned guarded parking, which rejects stale or retired
  ownership.

### Turn lifecycle

1. `handle_chat` resolves the model and discovers skills, then reuses the parked
   worker, redrives an existing registration, or launches fresh under the
   session's reserved chat ID (see "Chat identity and parking" in
   `supervisor/AGENTS.md`). A live ID, lost mailbox or rejection returns
   `session closed`.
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

### Driver handoff

Chat owns the bounded prompt channel, persistent token, finished flag and driver.
After a fresh commit is submitted, a chat-owned handoff task waits for the
actor's decision and starts exactly one driver on acceptance, none on rejection,
even if the wire requester has gone. It holds the chat's ID lock until the
decision arrives. The actor never takes an ID lock, and no mailbox wait holds
the run map.

### Chat gremlin reuse

To avoid paying definition-load and client-setup costs on every TUI message,
the gremlin is parked in the session between turns. Reuse conditions:
- The parked gremlin's id matches the handle's id.
- The handle's task is still alive (`!is_finished()`).

A stale handle can redrive only a parked live registration with no active
producers (`redrive_chat_gremlin`). If the actor rejects it, the run is stopped.

The per-turn model is rebuilt from the `PromptMsg` each turn, so a `/model`
change takes effect on the next turn without recreating the gremlin.

### Manual compaction

Compaction persists by replacing turn 1 before clearing later turns. If cleanup
fails, `/compact` returns an error without rolling back the replacement. No-ops
and failures before persistence leave history unchanged.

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
  turn's event loop races; soft marks the worker interrupted and preserves
  the per-turn artifact, hard clears both. Execution teardown revokes input;
  terminal display remains on the event bus.

Stop wakes/cancels admitted work before waiting on the lifetime barrier, including
work still in setup or terminal cleanup; waiting first can deadlock.

### Background jobs

`Gremlin::init_chat` installs a shared optional `JobTable` for Bash commands
and delegated Tasks. A Bash command reaching its foreground timeout can transfer
its `RunningCommand` to this table. The persistent pump and `bash://<id>` stream
survive normal turns and soft/hard turn cancellation; background bytes remain
readable through Read/Grep, without streaming tool lines into a finished turn.
Background Tasks return a `task://<id>` reference; their completion notices
include the worker report. Task URIs are not Read/Grep streams. Bash and Task
schemas expose optional `run_in_background` only when background ownership is
available. Headless and nested Task runtimes have no session-owned table.

The owning session inspects and controls the table through the session-only
`background` op (see `supervisor/AGENTS.md`). The TUI reconciles its running
count from authoritative lists.

Before each operator prompt, `run_turn` prepends running and newly finished job
notices. An explicit `chat` request with literal `wake: true` rejects any `text`,
`target`, or `nonce` field, including empty or null values. `handle_chat` queues
an optional decision oneshot (present only for wakes) with the normal per-turn inputs; no socket
writer enters the prompt queue. `run_turn` reserves preamble notice receipts;
`TaskJobs::request_notice` reserves receipts at model-request boundaries. It
propagates errors for owned jobs; for borrowed jobs it collects receipts for the
turn without taking errors.
Request notices are appended only with a completion receipt, including any
running siblings in that batch; running-only repeats are suppressed. Without
a completion receipt, a wake's `run_turn` re-parks the gremlin before
sending `Empty`, without creating a turn or publishing events. `handle_chat`
owns exactly one request-scoped reply: `{"type":"ok","started":false}` for
`Empty`, or the usual enqueue acknowledgment for `Admitted`. Admission carries a
release oneshot: the driver waits until the handler attempts its acknowledgment
before producing turn events. Dropping the handler or release sender also releases
this wait; admitted execution proceeds independently of client liveness. No decision
sender is retained while waiting. Dropped undecided wakes receive a handler-owned
request error; missing gremlins still emit a correlated Error, and queued prompts
drained on shutdown still publish a terminal event. A successful wake uses
the normal repository-context/skills preamble plus job notices, without a
separator or synthetic operator text. `TurnRunner` owns receipt delivery and
restoration once a turn proceeds.

The TUI coalesces current-chat completion events (except `stopped`) into one wake
due flag and submits a wake when session chat is idle. Interrupts hold automatic
wakes until an explicit operator prompt; `/clear` drops both due and held state.
Wakes preserve composer text and history. A `started: false` reply removes only
the matching tentative turn and its `background jobs finished` label, leaving
earlier transcript and drafts intact. The daemon never starts a model turn from
completion events alone.
Discarding or replacing chat, or closing the session, stops jobs through the
registry's stop path before terminal publication.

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
| Change cancellation behavior | `turn.rs::handle_cancel_chat`; `turn_runner.rs::TurnRunner` cancel/terminal methods |
| Change gremlin reuse policy | `mod.rs::reusable_chat_gremlin_id`, `spawn_fresh_chat_gremlin` |
| Change env resolution | `mod.rs::resolve_chat_env` |
| Handle a new terminal path | add a method to `turn_runner.rs::TurnRunner` |
