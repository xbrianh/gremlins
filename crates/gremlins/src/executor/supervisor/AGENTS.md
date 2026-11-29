# supervisor/ — the daemon layer

The supervisor is the single-instance daemon that owns the global run map,
the socket accept loop, and all op dispatch. It runs as `gremlins serve` and
is spawned by the CLI for every command that needs a daemon (`launch`, `stop`,
`resume`, `ls`, etc.).

The module was split from a monolithic `supervisor.rs` during the
`break-executor` refactor. `mod.rs` remains the hub: it holds the accept loop,
`dispatch_op`, shared helpers (`ok_response`/`error_response`),
and re-exports. The `RunHandle`/`RunState` types live in `run_registry.rs`, and
`CurrentTurn` in `chat/mod.rs`.

## File map

| File | Role |
|---|---|
| `mod.rs` | Hub: module declarations, accept loop (`run_supervisor`, `handle_connection`), `dispatch_op`, `ok_response`/`error_response`, and all pub(crate) re-exports. |
| (bus crate) | The global event bus (`Bus<EventKind>`), `init_bus`, `subscribe_all`/`subscribe_run`, `emit_event`, `SharedWriter`, `BusSubGuard`, and `ConnectionGuard` live in the `gremlins-magic-bus` crate (`concrete.rs`, `connection.rs`). |
| `rpc.rs` | `ReplyWriter`: request-local reply correlation over the bus crate's domain-neutral `SharedWriter`. Only unidentified `ok`/`error` replies inherit the request id; events and explicit receipt ids are unchanged. |
| `lifecycle.rs` | Child gremlin lifecycle: `setup_gremlin_channels`, `run_gremlin_task`, `spawn_log_writer`, `reap_client_for`, `terminate_and_reap`, and `LogRelay`. |
| `run_registry.rs` | `RunHandle`/`RunState`/`LaunchResult` types plus the lock-protected `RunRegistry` owning the run map, connection counter, and chat-id sequence. |
| `log_handler.rs` | Streaming log handler (`handle_log`) and `LogSource` enum. |
| `attachment.rs` | Passive `handle_watch`: filtered run/stage/invocation bus display, lifecycle, and replay. No control ownership or pause-on-entry. |
| `input.rs` | Exact execution input IO: use the session/global binder, then deliver commands/receipts independently of display. |
| `session.rs` | Client session IO layer: `run_session_listener`/`run_session_dispatcher`, `handle_session_main`/`handle_session_op`/`handle_session_aux`, and `verify_session_id`. Uses `SessionTaskHandle` for session state and `RunRegistry` for run operations. |
| `session_task.rs` | Per-session state owner: `SessionState`, `SessionTaskMsg`, `SessionTaskHandle`, `spawn_session_task`/`run_session_task`, and teardown. Owns exact input resolution (`bind_global` / `SessionTaskHandle::bind_input`), `BoundInput`, session input claims, parked chat gremlins, current turn, reserved session chat run id (`chat_run_id`), listener and auxiliary tasks. |
| `prompt_msg.rs` | `PromptMsg` shared by the session and chat turn loop. |
| `state_view.rs` | `StateView` — a uniform JSON snapshot of a gremlin's state across live (run map) and persisted (disk) sources. Used by the read-only query ops. |
| `chat/` | TUI chat turn lifecycle. See `chat/AGENTS.md`. |
| `ops/` | Socket op handlers. See `ops/AGENTS.md`. |
| `tests.rs` | Integration tests for supervisor internals: channel losslessness, chat gremlin reuse, model resolution, artifact reads, env fallback, compaction, etc. |

## Architecture

### Daemon lifecycle

1. `gremlins serve` calls `run_supervisor`, which binds the Unix-domain
   socket, initializes the event bus and connection counter, and enters the
   accept loop.
2. Each connection spawns `handle_connection`, which reads JSON-line
   requests, dispatches via `dispatch_op`, and writes JSON-line responses.
3. Session-bearing connections (`handle_session_main`) additionally spawn
   the session listener and dispatcher for sideline sockets (log, watch,
   input).

### Run map

The shared `RunRegistry` owns a lock-protected `HashMap<String, RunHandle>`
and is the single source of truth for running gremlins. It also owns the
connection counter, per-id locks, chat-id sequence, and pending-output scopes.
Each `RunHandle` carries:
- A cancel token and abort flag
- The tokio task handle
- A `watch::Sender<RunState>` for status broadcasts
- A log flush handle for persisted-history handoff
- An `InteractiveHandle` for observation and exact execution inbox lookup
- The gremlin's `StateStore`
- A bus `Subscriber<EventKind>` for the lossless log writer

`RunRegistry::handle_run_finished` removes the entry, publishes the terminal
`RunState`, emits the terminal bus event, and releases the log subscription.
If a stop already removed the entry, completion is a no-op; stop paths own
that terminal publication and cleanup.

### Op dispatch

`dispatch_op` routes by the JSON `"op"` field:

| Op | Handler | Module |
|---|---|---|
| `launch` | `handle_launch` | `ops/control.rs` |
| `stop` | `handle_stop` | `ops/control.rs` |
| `resume` | `handle_resume` | `ops/control.rs` |
| `rm` | `handle_rm` | `ops/control.rs` |
| `ls` | `handle_ls` | `ops/query.rs` |
| `status` | `handle_status` | `ops/query.rs` |
| `info` | `handle_info` | `ops/query.rs` |
| `artifact` | `handle_artifact` | `ops/query.rs` |
| `snapshot` | `handle_snapshot` | `ops/query.rs` |
| `model` | `handle_model` | `ops/model.rs` |
| `chat_model` | `handle_chat_model` | `ops/model.rs` |
| `compact` | `handle_compact` | `ops/model.rs` |
| `log` | `handle_log` | `log_handler.rs` |
| `watch` | `handle_watch` | `attachment.rs` (connection handoff) |
| `input` | `handle_input` | `input.rs` (connection handoff) |
| `attach` | Rejected as retired on global and session sockets | `mod.rs`, `session.rs` |
| `chat` | `handle_chat` | `chat/mod.rs` |
| `create_session` | `handle_create_session` | `ops/mod.rs` |
| `session_stop` | `handle_session_stop` | `ops/control.rs` |
| `replace_chat` | `SessionTaskHandle::replace_chat` (session main socket only) | `session.rs`, `session_task.rs` |

`replace_chat` replies `{ "type": "ok", "chat_run_id": "chat-…" }` after
retiring the old chat. It preserves the session id, main socket, listener and
auxiliary sockets. Retirement cancels the persistent chat task, waits for the
turn's done signal, removes/stops/reaps old run ids, then reserves a new id
without creating a run. Closed/torn-down sessions reject replacement.

### Conservative run replay

- Passive `watch` opts into history with `"replay": true`. Its `watched`
  acknowledgment echoes the run and optional stage/invocation selectors;
  replay sends a checkpoint before live delivery. No attachment capability is involved.
- Replay atomically snapshots the bounded in-memory bus journal and registers
  live delivery. It sends `history_gap` when history is incomplete, retained
  display frames with their original `sequence`, then `replay_checkpoint`
  (`complete`, `through_sequence`, `evicted_through_sequence`) before live frames.
  Live run display frames carry `sequence` even without replay negotiation.
- Incomplete replay also sends applicable `persisted_tail` frames after the gap
  and before retained bus events. These raw log/agent/exec tails may overlap
  retained/live output; `through_sequence` and `covered_sequences` are null.
  Exact `stage_run_id` selectors never receive unscoped persisted tails.
  Shared blob and committed-definition readers live in `persisted.rs`.
- Completeness is conservative and bus-global: any eviction or retention omission
  makes it false, even for unrelated run filters. This is an in-memory cut, not
  proof that a disk tail covers live output. Lag-tolerant delivery can still lag.
- Session `read_blob` preserves raw log/agent/exec lines and metadata, returning
  `through_sequence: null` and `covered_sequences: null`. Exec `.events` sidecars
  are neither written nor trusted: process-local sequence values can collide
  across restarts. Empty/missing tails also assert no coverage.
- `log` with `"replay": true` sends persisted `log_line` history followed by a
  `replay_checkpoint` with `scope: "log"`, next-line `offset`, `complete`, and
  `through_sequence` before following live output. A missing persistence cut
  yields `complete: false` and `through_sequence: null`; clients need not read disk.
- Ordinary full operational `log` follow retains its separate log-writer
  persistence cut: the serialized writer snapshots persisted content and its
  sequence for history/live suppression. Bounded tails use zero coverage.
- Bus journal insertion, snapshotting, and subscription registration are atomic
  under the bus mutex; persistence/read callbacks run outside it. No disk I/O
  under that lock, and no atomic publication/persistence guarantee. Compatibility
  bus read helpers return zero rather than asserting a persisted replay cut.
- Exact execution-scoped persisted agent history/live merging remains deferred;
  neither correlation metadata nor replay checkpoints establish that guarantee.

## Key invariants

- **`RunRegistry` is the only authority on liveness.** A gremlin is "live" iff
  it has an entry in the map. `StateView` checks the map first, then falls
  back to persisted state.
- **Run completion must reach registry cleanup.** Every normal task exit
  reaches `RunRegistry::handle_run_finished`; stop paths remove and reap
  the run themselves. Both paths publish terminal state and release log
  subscriptions.
- **Session sockets are per-session.** Each TUI session gets a dedicated
  Unix socket (`<session_id>.sock`) for sideline channels (log, watch,
  input). The session id uses a `sess-` prefix to never collide with gremlin
  ids.
- **Chat gremlins are session-scoped.** A session owns its chat
  gremlins (in `session_task.rs::SessionState`); they are parked in
  `chat_gremlins` between turns. A turn
  removes its gremlin while running and re-inserts it when done.
- **Display is not input authority.** Bus display/lifecycle frames carry identity
  and descriptive `stage_type`, never a writable capability. Agent type does not
  guarantee backend input support or continued liveness.
- **Control is exclusive per exact execution.** `session_task::bind_global` and
  `SessionTaskHandle::bind_input` resolve the live inbox and claim canonical `(run_id, stage_run_id)` in `RunRegistry`; competing
  global/session input and targeted chat receive `controller_busy`. The claim's
  release/drop only releases ownership; session closure also releases its claims.
  A bound `detach` releases the claim immediately: `detached` acknowledges release,
  and the socket remains open to deliver outstanding final receipts. Neither
  detach nor disconnect sends resume or other controls.
- **Input commands are explicit.** A bound connection accepts only `message`,
  `pause`, `step`, `resume`, and `bail`; it cannot retarget a successor execution.
  Chat input requires the trusted owning session, not a request-supplied session id.
- **The event bus is global.** `init_bus` creates a single `Bus<EventKind>`
  on first access. Subscribers filter by run id via `subscribe_run`.

## Where to look for…

| You want to … | Look at |
|---|---|
| Add a new op handler | Add a function in the appropriate `ops/` sub-module, wire it in `dispatch_op` (`mod.rs`). |
| Change child launch/stop | `run_registry.rs::RunRegistry::launch_child` / `stop_and_reap` |
| Change the event bus | `gremlins_magic_bus::concrete` (`init_bus`, `subscribe_run`, `emit_event`) |
| Understand session lifecycle | `session.rs::run_session_listener` / `handle_session_main`; state in `session_task.rs::SessionState`, accessed through `SessionTaskHandle` |
| Debug a chat turn | `chat/turn.rs::run_turn` + `chat_handle.rs::ChatGremlinHandle` / `prompt_msg.rs::PromptMsg` |
| Understand passive watch / exact input | `attachment.rs::handle_watch`, `session_task.rs::bind_global` / `SessionTaskHandle::bind_input`, `input.rs::handle_input`, `run_registry.rs::ControllerClaim` |
| Read gremlin state for a query | `state_view.rs::state_view_for_id` |
| Change socket/lock protocol | `supervisor` delegates to `crate::executor::socket` |