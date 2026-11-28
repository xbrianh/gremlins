# Input session ownership — acceptance report

## Review follow-up

The historical accounting and validation below describe the original implementation,
not the review follow-up. The follow-up adds two narrowly scoped regression tests
(`released_binding_rejects_dispatch` and
`connected_one_shot_waits_for_slow_final_write`) and strengthens the existing
revocation ordering test using independently controlled closure and settlement.
The serving loop accepts its revocation future explicitly; production supplies
`sender.closed()`, while the test holds the original receipt pending until closure
is selected. This prevents the ready-receipt branch from masking a broken drain.

Submission now holds the binding's claim mutex through the synchronous send, so
session release prevents further sends from an old capability. Connected output
drains use the existing per-write five-second deadlines, not a 100-ms total cap.
Enqueue errors are written directly with that deadline. The 32-correction limit
is intentionally daemon-wide backpressure. Teardown racing settlement-task
registration may abort publication after enqueue; the closing session socket
signals loss of outstanding receipts. This is the same receipt-loss boundary as
disconnect, not a delivery guarantee after teardown.

Follow-up validation: six input owner tests and seven input rule tests passed;
the migrated paused-agent test also passed. `make fmt` ran. Full checks and tests
are reserved for the dedicated verify stage.

## Scope and evidence

Static review against `HEAD` (`fd13c72d23c52107bf6c43333ead1d41a3055217`). Counts below use `git diff HEAD`, not a historical migration baseline. The new, untracked `input_owner_tests.rs` is explicitly included. Paths below are relative to `crates/gremlins/src/executor/supervisor/` unless qualified.

Validation completed:

- `make check`: passed (format, Clippy and workspace check).
- `make test`: passed, 1,897 gremlins tests and 49 landscape tests, including the owner, rule, registry and paused-chat coverage cited below.
- Targeted `input::owner_tests`: all four passed.
- `make test-cli`: passed, including existing `daemon_client` receipt tests (567 unit tests passed, one ignored; integration suites also passed).
- `git diff --check`: passed.

## Ownership and shared serving

- Session input: `input.rs::handle_input` validates wire correlation, then calls `owner.bind_input(request)`. `SessionTaskHandle::bind_input` sends `BindInput` to the session mailbox. The handler in `session_task.rs` rejects closed/torn-down sessions and calls `resolve_input(request, registry, Some(&state.chat_ids))`.
- Targeted chat: `chat/mod.rs::handle_chat` routes requests with `target` to `input::handle_correction`. That handler also calls `owner.bind_input`, reaching the **same** mailbox handler and resolver. `correction` enqueues once while holding the claim, then releases it on success or failure, before receipt settlement.
- Global input: `handle_input` without an owner calls `session_task::bind_global`, which calls the **same** `resolve_input` with `None`. It cannot authorize chat input by supplying a session id in JSON.
- `resolve_input` validates the descriptor, checks registry liveness and trusted chat ownership, resolves the live inbox, checks nonce, claims canonical `(run_id, stage_run_id)`, then checks sender revocation. `BoundInput` holds that sender/identity and a releasable claim. Session state tracks weak claim references and releases claims on closure/teardown; claim drop also releases registry ownership.
- Streams enter `serve_bound_io`: a successful ACK is required before reading buffered commands. Closure/revocation outranks a ready ACK. ACK writes have a **5-second** timeout. Both streams and one-shot corrections use `serve_pending_io` and `PendingReceipts`; there is no separate chat settlement loop. Original receipt outcomes are drained before `ended` on execution revocation. Authority is released before the bounded **100-ms** output drain.

The CLI/backend branch referenced by this acceptance work was already absent at the baseline; its removal is not credited to this diff. There are no CLI edits or CLI tests added. Four owner-boundary tests are added in the daemon crate, described below.

## Exact removed test inventory: 30

Names were obtained by comparing test-attributed functions in `git show HEAD:<path>` with the worktree, and checking their removal in `git diff HEAD`. Modified surviving tests are not counted as removals.

### `input_adapter_tests.rs` — 4

1. `pending_ack_times_out_releases_claim_and_ignores_buffered_bail`
2. `confirmation_delivered_during_closed_selection_stays_delivered`
3. `bound_enqueue_error_always_has_request_id`
4. `full_inbox_bound_error_ignores_spoofed_chat_operation`

### `input_flow.rs` — 6

5. `failed_ack_releases_claim_without_pipelined_dispatch`
6. `timed_out_ack_releases_claim_without_pipelined_dispatch`
7. `revocation_wins_over_ready_ack`
8. `successful_ack_precedes_dispatch_and_retains_claim`
9. `held_correction_allows_second_claim_before_settlement`
10. `rejected_enqueue_releases_claim_before_return`

### `input_rules.rs` — 10

11. `internal_binding_does_not_require_wire_correlation`
12. `wire_correlation_validation_precedes_descriptor_validation`
13. `ineligible_binding_snapshots_are_rejected`
14. `binding_rejection_table_and_precedence`
15. `required_binding_rejections_are_correlated`
16. `chat_alias_frames_echo_client_selector_not_canonical_invocation`
17. `bound_commands_cannot_spoof_chat_error_correlation`
18. `enqueue_failure_emits_only_error_and_allocates_no_receipt`
19. `successful_routes_use_resolved_identity_and_optional_nonce`
20. `retired_chat_errors_match_attachment_frames`

### `input_state.rs` — 4

21. `internal_binding_without_req_id_acquires_and_releases_claim`
22. `revocation_during_successful_acquisition_rejects_and_releases_claim`
23. `busy_precedes_revocation_during_acquisition`
24. `ineligible_requests_never_acquire_claims`

### `tests/input_wiring.rs` — 5

25. `a_global_bound_queued_delivered`
26. `b_owned_session_targeted_chat_queued_delivered`
27. `c_competing_claim_rebind_after_disconnect`
28. `d_held_receipt_disconnect_synthesizes_no_command`
29. `e_revoke_held_dropped_ended_successor_has_no_input`

### `tests/session_chat_identity.rs` — 1

30. `announced_session_chat_execution_resolves_input_and_shares_exact_controller_claim`

Total: **30 removed, 4 added; net 26 fewer test functions** in this change. This is not a claim that every removed assertion has a one-to-one replacement.

## Test/support line accounting against HEAD

Physical diff lines include comments, attributes and blanks. Deletions and additions are counted separately, not inferred from test-function counts. For mixed files, only changed lines at/after the old/new `#[cfg(test)] mod tests` boundary count in the main table. Entire test files and the removed `tests.rs` test-module declaration count as test/support. Documentation and production code are excluded.

| Test/support portion | Removed | Added | Net removed |
|---|---:|---:|---:|
| `input_adapter_tests.rs` (entire file) | 215 | 0 | 215 |
| `input_flow.rs` test module (HEAD lines 41–170) | 130 | 0 | 130 |
| `input_state.rs` test module (HEAD lines 119–280) | 162 | 0 | 162 |
| `input_rules.rs` test module (HEAD boundary line 321) | 341 | 0 | 341 |
| `tests/input_wiring.rs` (entire file) | 262 | 0 | 262 |
| `tests/session_chat_identity.rs` | 156 | 0 | 156 |
| `tests/paused_chat.rs` | 91 | 46 | 45 |
| `tests.rs` removed `mod input_wiring;` | 1 | 0 | 1 |
| **NEW `input_owner_tests.rs` (entire file)** | **0** | **237** | **−237** |
| **Total, module/file accounting** | **1,358** | **283** | **1,075** |

Additional test-only plumbing outside those module boundaries:

- `input_rules.rs`: **18 deleted lines** in the two `#[cfg(test)]` helper blocks, `bind_wire` (HEAD 192–201) and `bind` (203–210). Thus its test/support deletion is **359**, not all 483 deleted lines. The remaining **124** deleted lines include production binding/snapshot and alias-frame machinery plus surrounding whitespace; the single added line is the production module comment. Whole-file net reduction is 482, not a test-only saving.
- `input.rs`: **12 deleted lines** for the test-only `bind` wrapper, including its doc comment and trailing blank (HEAD 23–34). The three-line adapter-test declaration is replaced by the three-line owner-test declaration: three removed and three added, **zero net**.
- Including these explicitly delimited plumbing changes gives **1,391 removed, 286 added: net 1,105 test/support lines removed**. Adjacent blank lines outside the stated helper ranges are not reclassified as test support.
- Deleted mixed files are not wholly credited as tests: `input_flow.rs` has **40 non-test lines** before its 130-line test module; `input_state.rs` has **118 non-test lines** before its 162-line test module. The two deleted module declarations in `mod.rs` are production wiring, not test support.

Reproduction: use `git diff HEAD --numstat` for whole-file deltas and `git diff HEAD --unified=0 -- <path>` for old/new line coordinates; split mixed-file changes at the boundaries above. For the new file, use `len(Path(path).read_text().splitlines())` (237); ordinary `git diff HEAD` omits untracked files. Do not add its 237 lines again once it is tracked and included in the diff.

## Surviving lower-level coverage

These tests remain in source; no run outcome is asserted here.

- Descriptor validation: `input_rules.rs::tests::descriptor_validation_table_and_canonical_id_precedence`, `retired_aliases_on_every_route`, and `chat_preflight_preserves_precedence_even_without_target`. `input_wire.rs::tests::inline_and_nested_descriptors_are_identical_and_borrow_original_strings` and `descriptor_error_table` retain exact selector decoding coverage.
- `PendingReceipts`: `input_rules.rs::tests::pending_limit_precedes_command_validation_and_settlement_frees_capacity` retains capacity/settlement checks. `duplicate_request_ids_settle_independently_and_revoke_does_not_retarget` checks independent tokens for duplicate ids, delivered/dropped outcomes, unresolved drops followed by `ended`, and immunity of successor tokens to late settlements. `command_actions_preserve_detach_capacity_limit_validation_precedence` and `command_decoding_and_errors_are_wire_exact` retain command validation coverage.
- Registry exclusivity: `run_registry.rs::controller_claim_tests::simultaneous_claims_have_exactly_one_winner` and `claims_are_exact_and_release_on_unwind` retain contention, exact-key separation and RAII/unwind release checks.
- Held revocation: `crates/gremlins/src/clients/execution_input.rs::tests::revoke_settles_queued_and_in_flight_but_preserves_delivery` holds a polled correction across revocation, checks queued/in-flight receipts become `NotDelivered`, prevents later incorporation, and preserves an already delivered receipt. `receiver_drop_revokes_polled_corrections` checks the receiver-drop variant.
- The paused-chat tests survive with direct `session.bind_input`/sender controls rather than redundant input sockets. `review_input_disconnect_keeps_real_agent_paused_until_cancelled` now releases/drops the claim directly, preserving the no-synthetic-resume assertion; its 100-ms pending-agent check is not an input socket EOF test anymore.

## Four new owner-boundary tests and precise timing gaps

All four live in `input_owner_tests.rs`. The fixture registers a real `InputRegistry` inbox and uses the real `RunRegistry` controller claims. IO is fake/in-memory: byte readers, a custom `AsyncRead`, closures and channels. **No socket, listener, provider connection or CLI process is used by these four tests.** They exercise serving helpers, not an end-to-end socket path.

| New test | Deliberately controlled gap and assertion |
|---|---|
| `ack_failure_and_timeout_release_without_dispatch` | A bail command is already buffered while the ACK writer either errors immediately or remains pending. Paused Tokio time advances by `WRITE_TIMEOUT` (**5 seconds**) for the timeout case. Neither case may enqueue bail, and a new real controller claim must succeed. A third case waits for an ACK-start channel signal, closes the owning session **while ACK remains pending**, and reacquires the claim before awaiting serving completion; the inbox remains empty. |
| `revoke_preserves_original_delivered_before_ended` | `RaceReader` first supplies a correction. On the next read poll—after enqueue, before the loop can observe its settlement—the callback removes and incorporates the correction, then revokes the registration in the same callback. Output must retain **`delivered` before `ended`**, not synthesize a drop. There is no sleep-based race. |
| `correction_releases_before_shared_settlement` | The inbox remains alive and unconsumed. Immediately after `correction` returns, its receipt is explicitly still `Empty`; a second real controller claim succeeds **before incorporation or settlement**. This checks release at enqueue return, not after waiting for delivery. |
| `failed_enqueue_releases_without_queued` | The real inbox is filled until `try_send` rejects. A correction is attempted **while capacity remains exhausted**. Before any drain or settlement, its result is an error and a second controller claim succeeds. Feeding that error into shared one-shot serving yields exactly one `error` frame and no `queued` frame. |

The 5-second ACK deadline and 100-ms output drain are implementation bounds, not measured performance results. These focused timing checks do not establish socket framing, session-listener routing, or full CLI integration coverage.
