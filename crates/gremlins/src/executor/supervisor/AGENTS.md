# supervisor/ — the daemon layer

The supervisor is the single-instance daemon that owns the global run map,
the socket accept loop, and all op dispatch. It runs as `gremlins serve` and
is spawned by the CLI for every command that needs a daemon (`launch`, `stop`,
`resume`, etc.).

`mod.rs` is the hub: it holds the accept loop, `dispatch_op`, shared helpers
(`ok_response`/`error_response`) and re-exports. `RunHandle`/`RunState` live in
`run_registry.rs`, and `CurrentTurn` in `chat/mod.rs`.

Run-ID exclusion, stop, terminal publication and the finished-checkpoint guarantee
are described in `executor/AGENTS.md`; this file covers what is specific to the
daemon.

## File map

| File | Role |
|---|---|
| `mod.rs` | Hub: module declarations, accept loop (`run_supervisor`, `handle_connection`), `dispatch_op`, `ok_response`/`error_response`, and all pub(crate) re-exports. |
| (event bus) | `gremlins-magic-bus` supplies generic `Bus<P>` primitives. `gremlins::events` owns `EventKind`, the global `Bus<EventKind>`, `init_bus`, subscription helpers, emitters, and usage stats. |
| `connection.rs` | Supervisor-local `SharedWriter` socket writes and closure-based `ConnectionGuard` connection accounting. |
| `rpc.rs` | `ReplyWriter`: request-local reply correlation over `connection.rs`'s `SharedWriter`. Only unidentified `ok`/`error` replies inherit the request id; events and explicit receipt ids are unchanged. |
| `lifecycle.rs` | Child gremlin lifecycle: `setup_gremlin_channels`, `run_gremlin_task` and `reap_client_for`; setup installs the shared `executor/run_log.rs::RunLog`. |
| `run_registry.rs` | `RunHandle`/`RunState`/`LaunchResult` types plus `RunRegistry`: run map, per-run-ID locks, checked admission, connection counter and chat-id sequence. |
| `attachment.rs` | Live-only passive `handle_watch`: filtered run/stage/invocation bus display and lifecycle. |
| `input.rs` | Exact execution input IO: use the session/global binder, then deliver commands/receipts independently of display. |
| `session.rs` | Client session IO layer: `run_session_listener`/`run_session_dispatcher`, `handle_session_main`/`handle_session_op`/`handle_session_aux`, and `verify_session_id`. Uses `SessionTaskHandle` for session state and `RunRegistry` for run operations. |
| `session_task.rs` | Per-session state owner: `SessionState`, `SessionTaskMsg`, `SessionTaskHandle`, `spawn_session_task`/`run_session_task`, and teardown. Owns exact input resolution (`bind_global` / `SessionTaskHandle::bind_input`), `BoundInput`, session input bindings, parked chat gremlins, current turn, the reserved chat run ID, atomic fresh/redrive parking and handles, listener and auxiliary tasks. |
| `prompt_msg.rs` | `PromptMsg` shared by the session and chat turn loop. |
| `store.rs` | Live-first `resolve_view_for_id` returns a fallible-status `GremlinView` or a wire error, preferring registered backing over persisted backing; `read_definition` reads committed definition bytes through that view in a blocking task. |
| `chat/` | TUI chat turn lifecycle. See `chat/AGENTS.md`. |
| `ops/` | Socket op handlers. See `ops/AGENTS.md`. |
| `tests.rs` | Integration tests for supervisor internals: chat gremlin reuse, model resolution, artifact reads, env fallback, compaction, etc. |


## Architecture

### Daemon lifecycle

1. `gremlins serve` calls `run_supervisor`, which binds the Unix-domain
   socket, initializes the event bus and connection counter, and enters the accept loop.
2. Each connection spawns `handle_connection`, which reads JSON-line
   requests, dispatches via `dispatch_op`, and writes JSON-line responses.
3. Session-bearing connections (`handle_session_main`) additionally spawn
   the session listener and dispatcher for sideline sockets (log, watch,
   input).

The daemon is idle only with zero connections, an empty run map and zero
in-flight stops, observed together under the map read lock. In-flight stops are
counted as work, not membership; a guard decrements the count exactly once and
rechecks idle.

### Run map

The shared `RunRegistry` owns the run map (`HashMap<String, RunHandle>`), the
connection counter, in-flight stop count, per-run-ID locks, chat-ID sequence and
pending-output scopes. It is the only authority on liveness: a run is live iff
it is in the map.

Each `RunHandle` carries:
- A cancel token and abort flag
- The tokio task handle
- A `watch::Sender<RunState>` for status broadcasts
- One non-cloneable `TerminalOwner` retaining registered backing and terminal authority
- An `InteractiveHandle` for observation and exact execution inbox lookup
- An optional shared `JobTable` table (session chat only)

Every operation that mutates a run goes through a registry method that holds the
run's ID lock for the whole operation and calls one Gremlin operation:

| Operation | Registry | Gremlin |
|---|---|---|
| Launch | `launch_ready_with_outcome` → `launch_locked` | `prepare_daemon`, `PreparedPipeline::save_options` |
| Resume | `resume_run` → `launch_locked` | `prepare_resume` |
| Stop | `stop_for_control`, `stop_run`, `stop_for_retirement`, `ChildStop` | `stop_orphan` when not live |
| Remove | `remove_run` | `remove(id, purge)` |
| Artifact put | `put_artifact` | `put_finished_artifact` |
| Parallel child | `lock_inactive` → `launch_child` | `fork_with_context`, `admit_fresh_child` |

Artifact put and resume reject live runs. Handlers validate wire
fields and format the result; they never receive a writable `Gremlin`, store or
lock.

`launch_locked` requires vacant membership, then under one map write guard and
without awaiting it activates persisted policy, sets up channels and the run
log, transfers the `TerminalOwner`, spawns the go-gated task, inserts membership
and installs the optional first-launch receipt. It then unlocks, emits
`RunStarted`, releases the ID lock and sends go.

Every normal task exit reaches `RunRegistry::handle_run_finished`, which removes
the entry and keeps the map lock through owner finish and receipt resolution. A
publication failure forces watch `stopped`, a `Failure` receipt and one
`RunFailed` event. If a stop already removed the entry, completion is a no-op.

Reads never take a lock. `get_run_view` captures a registered run's backing
under the map lock and builds a `GremlinView` after releasing it;
`store.rs::resolve_view_for_id` prefers registered backing and falls back to
`GremlinView::persisted`. Status errors don't prevent artifact or definition
reads. Listings use Gremlin's catalogue and open nothing.

### Chat identity and parking

`RunRegistry::reserve_chat_id` scans occupied `chat-` families once and draws
`chat-{seq:04x}` candidates from a monotonic sequence, skipping live or
on-disk IDs. It creates nothing. Pipeline IDs never use the `chat-` prefix.

A session holds at most one reserved chat run ID. A fresh chat takes that ID
with `lock_inactive`, creates the worker with `Gremlin::init_chat`, and submits
it in one `CommitFreshChat` request. The session actor checks the reservation,
session eligibility, handle ID and an empty parked slot, then calls
`RunRegistry::register_chat` and parks the worker. Setup failure keeps the same
reserved ID.

Redrive reuses an existing live worker: `RunRegistry::redrive_chat_gremlin`
clears stale invocations and swaps its cancel token. A rejected redrive stops
the run. `ReinsertGremlin` returns a worker after a turn and checks membership,
ownership, worker ID and vacancy.

Chat turns hold an admitted lifetime from setup through cleanup. Stop cancels
producers before waiting for that lifetime, so blocked setup can wake and
release it.

`replace_chat` retires the current chat (cancel, wait for the turn, stop and
reap its runs) and reserves a new ID, keeping the session, its sockets and
listener. It replies `{ "type": "ok", "chat_run_id": "chat-…" }`.

### Op dispatch

The global socket routes by the JSON `"op"` field. `handle_connection` handles
`oneshot` and the dedicated connection handoffs directly; it routes the other
ops through `dispatch_op`:

| Op | Handler | Module |
|---|---|---|
| `version` | Inline version response | `mod.rs` |
| `launch` | `handle_launch`; with `wait: true`, handoff to `serve_launch_wait` / `handle_launch_wait` | `mod.rs`, `ops/control.rs` |
| `create_session` | `handle_create_session` | `ops/mod.rs` |
| `stop` | `stop_session_chat_gremlin`, then `handle_stop` | `ops/control.rs` |
| `resume` | `handle_resume` | `ops/control.rs` |
| `rm` | `handle_rm` | `ops/control.rs` |
| `status` | `handle_status` | `ops/query.rs` |
| `artifact` | `handle_artifact` | `ops/query.rs` |
| `snapshot` | `handle_snapshot` (read-only definition query, including live runs) | `ops/query.rs` |
| `model` | `handle_model` | `ops/model.rs` |
| `oneshot` | `handle_oneshot` | `ops/oneshot.rs` |
| `config` | `handle_config` | `ops/settings.rs` |
| `log_level` | With `id`, `handle_log_level`; otherwise daemon `apply` | `ops/log_level.rs`, `executor/daemon_log_level.rs` |
| `watch` | Handoff to `handle_watch` | `attachment.rs` |
| `input` | Handoff to `handle_input` | `input.rs` |

`oneshot` runs concurrently with the connection's other requests, which retain
sequential handling. Its reply carries its own `req_id`, and unfinished one-shot
requests are aborted when the connection ends. It does not open the event gate.

The session main socket routes through `session.rs::handle_session_op`:

| Op | Handler | Module |
|---|---|---|
| `chat` | `handle_chat` | `chat/mod.rs` |
| `chat_model` | `handle_chat_model` | `ops/model.rs` |
| `cancel_chat` | `handle_cancel_chat` | `chat/mod.rs` |
| `compact` | `handle_compact` | `ops/model.rs` |
| `background` | `handle_session_background` | `session.rs` |
| `stop` | `handle_session_stop` | `ops/control.rs` |
| `read_definition` | `handle_read_definition` | `session.rs` |
| `replace_chat` | `SessionTaskHandle::replace_chat` | `session_task.rs` |

Other session-main ops return an unknown-session-op error. Session auxiliary
connections accept only `watch` and `input`, using the same attachment handlers.

### Session background control

`{"op":"background","action":"list"}` returns `jobs`, including an
empty list before chat starts. Each row has `id`, `kind` (`bash` or `task`),
`label` (the command, or Task kind plus the first 80 prompt characters), `state`,
and numeric `duration_secs`: elapsed while running, fixed at completion. Both
kinds can be `running` or `stopped`; Bash also has `exit N` / `killed`, and Task
has `done` / `failed`. `action: "output"` or `"stop"` requires `id`, a full job
ID or unique prefix, not a URI; replies contain `output` or `message`. Unknown
or ambiguous IDs fail rather than choosing a job.

Only the owning session's current chat table is accessible; a request-supplied
`run_id` is ignored. The reply carries the chat `run_id` captured before any
await, so clients can reject results from a replaced chat.

The table publishes `JobStarted { id, kind, label }` and
`JobExited { id, kind, label, state, duration_secs }` events with the launching
execution's captured correlation and context. They do not directly
start model turns: current-run exits except `stopped` cause the TUI to request a
coalesced wake, labeled `background jobs finished`. TUI `/bg`, `/bg all`,
`/bg <id>` and `/bg stop <id>` use this op.

### Passive watch

- `watch` uses a dedicated connection: `watched` comes before live frames.
  It does not load prior output or persisted tails.
- Delivery is lag-tolerant: explicit `lagged` records report gaps without
  backpressuring producers.
- History comes from the run's stored log through `GremlinView::open_log()`,
  not from watch.

## Key invariants

- **Session sockets are per-session.** Each TUI session gets a dedicated
  Unix socket (`<session_id>.sock`) for sideline channels (log, watch,
  input). The session id uses a `sess-` prefix to never collide with gremlin
  ids.
- **Chat gremlins are session-scoped.** `session_task.rs::SessionState` owns a
  session's chat workers. Token restoration and turn clearing check token
  identity, so stale cleanup can't overwrite a replacement.
- **Display is not input authority.** Bus display/lifecycle frames carry identity
  and descriptive `stage_type`, never a writable capability.
- **Input binds to an exact execution.** `RunRegistry::get_live_input`
  returns only an interactive handle. `SessionState` owns the trusted chat IDs;
  the binder checks chat ownership before binding input. Several sessions may
  bind input to one execution; its inbox orders their inputs in arrival order.
  `detach` closes the binding; neither detach nor disconnect sends controls.
- **Input commands are explicit.** A bound connection accepts only `message`,
  `pause`, `step`, `resume`, and `bail`; it cannot retarget a successor execution.
- **Lock order.** Never await an ID lock or join stop work while holding the run
  map, and never wait for another ID while holding a stop's ID lock.
- **The domain event bus is global.** `gremlins::events::init_bus` constructs a
  single `Bus<EventKind>` on first access without starting background tasks.
  Subscribers filter by run id via `subscribe_run`. The generic
  `gremlins-magic-bus` crate has no singleton policy.

## Where to look for…

| You want to … | Look at |
|---|---|
| Add a new op handler | Add a function in the appropriate `ops/` sub-module, wire it in `dispatch_op` (`mod.rs`). |
| Change child preparation/launch/stop | `run_registry.rs::RunRegistry::lock_inactive` / `launch_child` / `ChildStop` |
| Change resume | `run_registry.rs::RunRegistry::resume_run`, `../gremlin/resume.rs::Gremlin::prepare_resume` |
| Change the event bus | `gremlins::events` (`events/concrete.rs`: `init_bus`, subscriptions, emitters); generic routing in `gremlins-magic-bus` |
| Understand session lifecycle | `session.rs::run_session_listener` / `handle_session_main`; state in `session_task.rs::SessionState`, accessed through `SessionTaskHandle` |
| Debug a chat turn | `chat/turn.rs::run_turn` + `chat_handle.rs::ChatGremlinHandle` / `prompt_msg.rs::PromptMsg` |
| Understand passive watch / exact input | `attachment.rs::handle_watch`, `session_task.rs::bind_global` / `SessionTaskHandle::bind_input`, `input.rs::handle_input` |
| Read gremlin state for a query | `ops/query.rs::state_view_for_id`, `store.rs::resolve_view_for_id`, `RunRegistry::get_run_view` |
| Change socket/lock protocol | `supervisor` delegates to `crate::executor::socket` |