# ops/ — socket op handlers

The ops sub-module contains control and session socket handlers grouped by
category: lifecycle mutations, queries, and configuration. Connection handoffs
and session routing live in the parent supervisor modules.

`mod.rs` re-exports all handlers and also contains `handle_create_session`,
the coordinating factory that creates a new TUI session.

## File map

| File | Role |
|---|---|
| `mod.rs` | Re-exports all handlers from sub-modules. Contains `handle_create_session`: binds a per-session Unix socket, spawns a session task (`SessionState` / `SessionTaskHandle`), reserves a chat run ID in the session actor, reports it as `chat_run_id`, and starts the session listener. |
| `control.rs` | Lifecycle-mutating ops: `handle_launch`, `handle_stop`, `handle_resume`, `handle_rm`, `handle_session_stop`, `stop_session_chat_gremlin`. Also launch helpers: `parse_stage_inputs`, `resolve_filepath_source_values`, and `validate_launch_inputs`. |
| `query.rs` | State inspection ops: `handle_status`, `handle_artifact` (read + write path), `handle_snapshot`. Shared live-first read-only view resolution lives in `supervisor/store.rs`. |
| `model.rs` | TUI model configuration ops: `handle_model` (show/set/clear the TUI chat model override), `handle_chat_model` (read the effective chat model for a session), `handle_compact` (compact conversation history). |
| `oneshot.rs` | Global `oneshot` op: load project settings, resolve the requested model, and send one message without run or chat state. |
| `settings.rs` | `handle_config`: inspect effective project settings. |
| `log_level.rs` | `handle_log_level`: change a registered run's log level. |


## Architecture

### Handlers are wire adapters

`supervisor/mod.rs::dispatch_op` routes global requests by the JSON `"op"`
field; `session.rs::handle_session_op` routes session-main requests. The exact
route tables, including connection handoffs, are in `supervisor/AGENTS.md`.
Handlers receive request JSON and the registry or session handle they need,
and return JSON response values. Streaming attachment handlers live outside
`ops/` and write directly to the shared writer.

A handler validates and decodes wire fields, calls one `RunRegistry` operation,
and formats the result. It never opens writable storage, takes an ID lock,
receives a writable `Gremlin`, or decides run eligibility. The registry holds
the run's ID lock and calls Gremlin (see the table in `supervisor/AGENTS.md`).
Read-only queries and artifact reads take no lock.

### Launch flow

`handle_launch` (in `control.rs`):
1. Validates the request (`validate_launch_inputs`).
2. Resolves filepath source values relative to the project root
   (`resolve_filepath_source_values`).
3. Loads the pipeline definition.
4. Awaits `Gremlin::prepare_daemon`, receiving an opaque `PreparedPipeline` that
   pairs the worker with its ID lock. Creation errors reply
   `failed to create gremlin`.
5. Calls `PreparedPipeline::save_options` with the escaped command and optional
   `RunLogLevel`. On failure, awaits `cleanup_failed_options()` (purge, then
   release the lock) and replies `failed to persist launch options`.
6. Passes the `ReadyPipeline` to `RunRegistry::launch_ready_with_outcome`.

### Stop flow

`handle_stop` validates the ID and awaits `RunRegistry::stop_for_control`. It
replies `stopping` for a live stop, returns the publication diagnostic on
failure, and translates persisted outcomes. Reaping and events belong to the
registry's stop task and survive cancellation of the handler.

Chat ownership is relinquished before the ID lock is taken.
`handle_session_stop` removes local ownership, takes the parked worker and
drains the local turn; if this session doesn't own the ID it calls
`stop_session_chat_gremlin` against the daemon's shared `SessionRegistry`.
Global control uses the same helper. Either way, `handle_stop` is then called
exactly once.

### Session chat creation

`handle_create_session` reserves a chat run ID with
`RunRegistry::reserve_chat_id`, installs it with
`SessionTaskHandle::reserve_chat_run_id`, and replies with it as
`chat_run_id`. Reservation creates no backing, lock or membership. Creation
failure tears down the session and listener. Fresh chat launch and parking
belong to `chat/` and `session_task`.

### Query path

- `handle_status` uses `state_view_for_id`: registered `status_view` first,
  then `GremlinView::from` for persisted status and orphan classification.
- Artifact and definition reads use `supervisor/store.rs::resolve_view_for_id`.
  A missing run is `unknown gremlin {id:?}`; other errors are
  `gremlin {id}: {e}`. Callers propagate these responses unwrapped.
- Listings consume Gremlin's catalogue and never open a run by ID.
- `handle_snapshot` is a read-only definition query through `resolve_view_for_id`
  and `GremlinView::definition_bytes`; it also works on live runs.
- Artifact put is the mutating exception: it uses `RunRegistry::put_artifact`,
  rejects live runs, and requires persisted `done` or `stopped`.

## Manual compaction

Each attempt tries eligible server compaction first, then a local handoff on the
same messages if the server is skipped or unsuccessful. The summary replaces the
whole committed history, including short chats; no recent-turn tail is retained.

`handle_compact` owns session selection, same-ID turn exclusion, taking the parked
worker, and checking its interruption state through Gremlin. Interrupted workers
are reinserted before rejection. Otherwise it passes the shared compaction state
and static chat-system fallback to `Gremlin::compact_chat`, then awaits guarded
reinsertion exactly once on every ordinary result before formatting a response.

`gremlin/compaction.rs` builds the client from the worker definition's default
model, reconstructs full history, runs one compaction attempt and persists the
result. Saved request context is preserved verbatim; the fallback system prompt
applies only when the whole context is absent. Only a persisted summary returns
`Ok(Some(CompactionReport))`; `NothingToCompact` returns `Ok(None)`.

`None` returns an `ok` no-op with `{"compacted": false, "reason": "nothing to
compact"}`. `NoBackend` and `LocalSummaryFailed` retain their Display errors,
including the server decision. Reports retain `server_decision` for the TUI's
local-fallback explanation.

## Key invariants

- **Controls mutate; queries inspect.** Control ops change `RunRegistry` and
  gremlin state. Query ops are read-only, except artifact put, which requires
  a finished, non-live run.
- **Model ops are session-scoped.** `handle_model` sets a global TUI config
  override; `handle_chat_model` reads the effective model for a specific
  session: a nonempty recorded label on the parked worker, else the registry's
  live status model for that session key.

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