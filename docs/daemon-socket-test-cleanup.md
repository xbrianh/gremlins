# Daemon socket test cleanup — complete

Baseline: `632d987a3`. Completion requires both the caller audit and the four Make gates below; all passed on the resulting worktree.

## Size and scope

Net test/support reduction: **3,496 physical lines** against the baseline: 3,860 removed, 364 added, including the new 286-line session-task owner test file. Moves count zero. Documentation is excluded. Feature declarations and test-only hooks are included. No production protocol or runtime behavior changed. Separately, removing the test-only constructor fields collapses the production `Self {`, `tx,`, `}` initializer to `Self { tx }`: 3 production lines removed, 1 added, a formatting-only reduction of 2. Combined Rust/manifest reduction is **3,498 lines** (3,863 removed, 365 added).

## Deletions and owners

| Group | Disposition / owner |
| --- | --- |
| Nine supervisor chat-pair tests and prompt/ACK/poll helpers | Deleted, no wire replacement. Direct `resolve_chat_env_*`, model-op validation, and `executor::run::resolve_model_spec_*` tests own configuration choices. Parked/live lookup now has a direct session-state test below. |
| Entire `session_chat_bus.rs` | Deleted with prompt peers, provider and stalled-reader machinery. Event construction/publication belongs to producer `run_agent::cmd_chat_*`; retention/filtering belongs to bus; identity belongs to session task. No replacement delivery scenario. |
| Entire socket-bound `session_chat_identity.rs` | Deleted factory, path checks, long reuse scenario and overlapping reservation checks. Three direct session-task replacement proofs below own the distinct ordering/rejection decisions. |
| Entire `paused_chat.rs` | Deleted four paired-socket scenarios and the non-socket bind/real-agent scenario. Existing agent pause/cancel and input-owner release/no-send proofs own those effects. No disconnect/backpressure simulation. |
| `main_socket_eof_still_tears_down_session` | Deleted outright. Direct session-task teardown proof below owns effects; inspection of `run_session_main_reader` confirms EOF calls teardown. |
| Agent accounting watch fragment | Deleted `handle_watch`, pair, replay parser and replay-only setup/assertions. Retained producer correction history, usage events, ledger and next-turn accounting. Observation belongs to stream/attachment/bus owners. |
| Seven backend ArtifactTestSupervisor acceptance paths | Deleted DSL/provider/checkout-CLI/supervisor paths. Existing `dsl_done` tests own exit classification, launch errors, bounded diagnostics and process-group cancellation; tree-snapshot tests own changed/unchanged capture and operational errors. No replacement supervisor or fake CLI. |
| Backend standalone cancellation acceptance duplication | Deleted redundant process-group scenario and checkout build/PATH plumbing; direct `dsl_done` cancellation tests remain. |
| CLI artifact persisted subprocess matrix | Deleted persisted snapshots, mixed fixtures and registered-read arm. Retained pre-dispatch argument, UTF-8 and invalid-config cases. Store resolution, scope revocation and handler request validation have existing owners. No daemon subprocess replacement. |
| Magic-bus socket writer fixtures | Deleted both pairs. JSON roundtrip added no bus policy proof, so no replacement. Closure latch gets direct state coverage below. In-memory bus history/filter/eviction tests remain. |
| Client bootstrap / transport / native input | Only the three socket tests below remain. Deleted native-input handshake fixture and all five pair scenarios without duplex/channel substitutes; payload validation and PendingReplies tests remain. Queue/pending owners retain overflow, matching, failure and disconnect decisions. |
| Client repeated stream/session cases | Deleted idle-session log lag lifecycle and duplicate stream reconnect/replay cases; owner list below identifies every survivor. |

Deleted shared fixtures/hooks: `artifact_test_support.rs`, its module/export, `artifact-test-support` feature and CLI dev-feature selection; chat turn gates and announcement-only test metadata; dead GitSandbox environment/root accessors. No public test API was introduced.

## New direct tests and otherwise-uncovered guarantees

All five daemon tests live in `session_task_owner_tests.rs`, included inside the session task module, not in ops or a caller integration suite. They seed state/tasks directly and do not deliver chat requests.

- `replacement_cancels_waits_and_retires_without_closing_session`: held current turn is cancelled before waiting; old registered run remains until release, then is retired; a new reservation retains the live session. Replaces the unique ordering proof formerly bound to a listener.
- `replacement_rejects_closed_session_without_changing_reservation`: closed-session replacement rejects without altering the existing reservation.
- `replacement_commit_after_close_does_not_publish_reservation`: closure while retirement is held prevents publishing the replacement reservation; no prior direct failed-commit proof remained.
- `teardown_releases_resources_waits_for_turn_and_reaps_owned_run`: direct teardown aborts owned tasks, releases controller claims, cancels/waits for held turn and removes/stops the owned run; both listener-abort choices and idempotence are exercised. This is the single owner proof for effects formerly observed through EOF. It starts no backend process; backend-specific process reaping is covered by cancellation owners, not a new session integration.
- `chat_model_prefers_seeded_parked_model_then_live_fallback`: distinct seeded parked/live values distinguish precedence and in-flight fallback, including empty/absent models. Those direct lookup choices were otherwise lost with wire tests.

Magic-bus `reader_guard_latches_closure_for_current_and_future_receivers` exercises only guard/notification state, proving the latch remains visible to existing and future observers. No writer exchange or socket is involved.

No new tests for unrelated resolver global-prefix rules: this pass removes wire scenarios, not expands unrelated model selection coverage.

## Only surviving socket tests

- `daemon_client::bootstrap::tests::connect_only_does_not_create_state_or_lock`: missing socket connection yields an error recognized by startup policy, without creating startup state.
- `daemon_client::transport::tests::split_frame_is_read`: incomplete JSON read produces no frame; completing it produces the assembled frame.
- `daemon_client::transport::tests::peer_close_disconnects`: closing the peer surfaces a disconnect.

No chat turns, watch handshakes, receipts or daemon startup occur in these tests. The daemon has no socket tests.

## Every surviving session test and its single owned guarantee

### `chat_integration_tests.rs` — DaemonSession

| Test | Owned guarantee |
| --- | --- |
| `prompts_reuse_watch_and_deliver_output_before_ack` | Shared chat-watch delivery is available before prompt acknowledgment. |
| `changed_identity_cancels_old_output_before_waiting_for_queue_capacity` | Identity replacement retires obsolete output before event-queue backpressure. |
| `retirement_cancels_reader_and_rejects_late_ack` | Late acknowledgments cannot revive a retired epoch. |
| `held_submit_captures_epoch_before_clear_and_before_first_poll` | Submission captures its epoch at creation. |
| `clear_interrupts_pending_chat_open_and_failed_replacement_can_retry` | Replacement interrupts a held open and remains retryable after failure. |
| `async_subscription_cancel_interrupts_pending_handshake` | Subscription cancellation interrupts an unfinished open. |
| `async_subscription_reports_open_before_frames_and_reports_errors` | Subscription-open results precede subscription output. |
| `typed_input_preserves_exact_execution_and_reports_errors` | Typed input preserves execution identity in tagged results. |
| `missing_turn_is_generated_at_the_session_boundary` | Session submission supplies a missing turn ID. |
| `bounded_events_preserve_request_results_across_a_full_queue` | Session queue saturation cannot discard request results. |
| `typed_requests_route_to_transport_and_preserve_result_tags` | Typed requests preserve routing and caller result tags. |
| `retirement_waits_for_a_held_wire_write_before_replacing_chat` | Replacement cannot overtake an in-flight old submission. |

### `stream_tests.rs` — WatchStream

| Test | Owned guarantee |
| --- | --- |
| `replay_dedups_sequences_not_content` | Deduplication uses sequence identity, not content. |
| `daemon_history_gap_is_reported_once_across_replay` | Repeated history gaps are deduplicated across reconnects. |
| `daemon_history_gap_survives_a_full_output_queue_once` | Saturation preserves a gap notice exactly once. |
| `global_sequence_skips_in_filtered_watch_are_not_history_gaps` | Filtered sequence jumps do not invent gaps. |
| `overflow_is_nonblocking_and_reports_lag_without_another_frame` | Overflow emits lag without blocking input or needing a new frame. |
| `successful_first_retry_is_silent` | First-retry success emits no outage warning. |
| `first_recovery_closing_without_activity_warns_once` | Handshakes without fresh activity remain one outage. |
| `failures_warn_once_per_outage_and_recover` | Fresh delivery resets outage-warning eligibility. |
| `replay_only_reconnect_does_not_reset_outage_warning` | Replay/checkpoints alone cannot establish recovery. |
| `terminal_retained_on_overflow_follows_lag_and_stops` | Retained terminal follows lag and prevents reopening. |
| `pending_lag_drops_bursts_without_advancing_cursor` | Dropped bursts behind lag cannot advance delivery cursor. |
| `duplicate_terminal_does_not_stop_live_stream` | A cursor-covered terminal cannot end live delivery. |
| `general_opener_replays_each_scope_and_closes_without_extra_open` | Injected terminal policy ends replay without another open. |
| `log_replay_uses_offsets_and_preserves_multiline_sequences` | Log offsets distinguish lines sharing a sequence, with legacy fallback. |
| `subscription_terminal_matches_run_and_scope` | Plain-value terminal policy distinguishes run identity, exact invocation scope, turn endings and log completion. |

## Caller audit

Repeated all three plan search families over `crates`, plus command definitions in `.gremlins`, `.github` and Makefile. Followed callers and wrappers, including inline tests, test features, subprocess arguments, checkout/PATH helpers and newly changed helpers.

- `executor/socket.rs`, supervisor accept/dispatch/session listeners, CLI daemon startup, native input and production transport connect/bind hits are production paths. No test callers remain except the three allow-listed cases.
- Supervisor ordinary `tests::create_session` only spawns a session task; it does not call socket-binding `ops::handle_create_session`. Remaining input-owner task fixtures check server ownership, not caller delivery/replay/receipt lifecycles.
- `DaemonSession::connect` / `ensure_executor` callers are production spawn/TUI paths. Remaining CLI subprocess cases terminate in argument/config/help validation before dispatch; list-model/auth tests do not start a daemon.
- Session fake transport is confined to DaemonSession-owned tests; channels in WatchStream test its replay/cursor policy. No outside-session test drives a real or fake session delivery, replay, receipt or teardown lifecycle.
- HTTP/OAuth/provider listeners are unrelated mock-provider traffic and retained. Bus channels are in-memory history/filter tests, not socket replacements.
- No `ArtifactTestSupervisor`, `artifact-test-support`, `chat_pair_actor`, `cancel_paused_chat` or `build_checkout_cli` references remain under crates. The deleted `reserved_session` factory has no callers; two TUI test names containing that substring only test rendering/grouping from plain values.
- Overlay/workflow/Make commands invoke ordinary checks/test recipes, not daemon acceptance runs. No unclassified caller remains.

## Review follow-up

The split-frame proof now polls the production reader after buffering the prefix, before writing the suffix. Teardown also covers a session already marked closed by its reader. CLI argument and scope validation run directly in process; the no-executables backend test again has an empty per-Gremlin PATH. Production terminal predicates remain live and now have direct value-based identity/scope coverage. These follow-up edits are not included in the baseline reduction counts above.

Follow-up validation: `make fmt`, `make clippy`, targeted changed tests and `git diff --check` passed. Full check/test gates are deferred to the dedicated verify stage; the results below record the original cleanup validation.

## Validation

- `make check`: passed (format, clippy with warnings denied, workspace check).
- `make test`: passed, 1,869 gremlins tests and 49 landscape tests.
- `make test-cli`: passed, 546 unit tests, one ignored, plus all integration test binaries (10 tests).
- `make test-bus`: passed, 51 unit tests plus 4 integration tests.
- `git diff --check`: passed.

The contract document named by the plan (`designs/daemon-client-connections.md`) is not present in this checkout. This report marks the supplied cleanup plan complete without fabricating or replacing that contract.
