# Agent input test reduction

Scope: only `crates/gremlins/src/clients/agent/agent_loop/input_tests.rs` source edited; this evidence file is the requested artifact. Existing unrelated working-tree changes were left alone. Compared branch additions using `git diff main...HEAD`: agent input tests were added in full (705 lines); execution_input.rs and interactive/input_tests.rs are also branch additions.

## Removed -> actual retained coverage

Paths below are relative to `crates/gremlins/src/clients/`.

- `opening_and_dropping_native_handles_does_not_interrupt_or_request` -> agent `explicit_pause_survives_sender_drop_step_is_one_turn_and_resume_progresses`: opens two senders, drops the first, verifies the held agent remains pending with one request; drops the second after Pause and verifies no extra request or tool side effect. Step permits one turn, Resume completes.
- `queued_then_cancelled_before_poll_never_reaches_same_named_successor` -> execution_input `registration_is_hidden_until_cancellation_guard_is_installed` (pre/during-registration cancellation prevents publication and rejects stale input), `revoke_settles_queued_and_in_flight_but_preserves_delivery` (queued/polled receipts become NotDelivered, revoked incorporation cannot run, delivered receipts remain Delivered); interactive `cancellation_settles_queued_and_polled_input_without_consumer_progress` (synchronous settlement, stale sender rejection, same-stage successor starts empty and accepts fresh input even after old session drop).
- `factory_drop_retires_inbox_paused_agent_without_token_cancellation` -> interactive `factory_drop_wakes_next_input_on_paused_session_without_cancellation`: paused next_input is pending before teardown and wakes to None, with execution end latched and without Resume. Agent `held_tool_cancellation_and_retirement_wake_with_queued_correction` retains outer-loop factory-drop retirement coverage.
- `factory_replacement_retires_inbox_paused_agent_without_token_cancellation` -> interactive `replacement_wakes_next_input_on_paused_session_without_cancellation`: same paused-input wake/latching contract under replacement. Agent `held_tool_cancellation_and_retirement_wake_with_queued_correction` retains outer-loop replacement retirement coverage.
- Removed helper `retire_inbox_paused_agent`, now unused after deleting its two callers. Interactive owner tests share their existing `paused_next_input_ends` helper. Retained agent held-tool retirement test checks Cancelled result, no further model request, unpublished old input, and cancellation token set only for the explicit-cancel case (not drop/replace).

## Counts and invariants

- Agent input tests: 10 -> 6 (four whole tests removed).
- Helper functions: one removed (`retire_inbox_paused_agent`).
- Lines: 705 -> 539; net reduction 166 lines (git numstat: 1 insertion, 167 deletions, including import compaction).
- Only unused import removed: `InputRejected`; all other imports retained.
- All six unique agent tests retained unchanged: held-tool correction batching/side effects; held-tool cancellation and retirement; explicit Pause/drop/Step/Resume; partial correction receipts/history/system instructions/unread progress; Bail control versus literal correction text; two queued Step permits.
- Static comparison against HEAD verified that retained code is unchanged, allowing only whitespace at removed-block boundaries and the unused-import cleanup. Test attribute count verified 10 -> 6.
- `git diff --check -- crates/gremlins/src/clients/agent/agent_loop/input_tests.rs` passed.
- No tests run, as requested.
