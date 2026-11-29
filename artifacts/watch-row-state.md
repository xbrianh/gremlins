# Watch-row state cleanup

## Ownership and deletions

`App::watch_ids` is now the sole ordering/grouping policy for both navigation and rendering: running aggregates first, stable ID order, sorted children immediately below each aggregate, then sorted orphan invocations. It includes the reserved session aggregate exactly once. RenderContext carries that frame's IDs and borrows the live execution map; RunsView no longer keeps a second invocation representation, row snapshot, run-status map, or cloned execution map. The renderer's independent aggregate sort and no-snapshot fallback are deleted. The reserved idle ActiveRun remains presentation data only; it cannot add rows. Chat composition skips ordering entirely. Navigation computes order once per move rather than twice.

No persistent forwarding layer, invalidation system, or new cache was introduced. The old cache compared two cloned maps every frame, omitted reserved identity from its invalidation key, and still sorted aggregates separately during paint. Deleting it eliminates that stale-reservation hazard and makes highlight order necessarily match the displayed order.

Frozen pipeline replay snapshots remain separate authoritative state: PipelineSource/ExecutionReplay and replay checkpoint/gap semantics were not changed. Tests retain complete/incomplete, passive/inline, live-notification precedence, filtered replay, and frozen watch-ID checks. This checkout has no separate frozen `/ls` rendering view to remove or reconstruct.

## Coverage consolidation

- App tests combine run/invocation session identity and reserved registration, sibling/repeated execution selection and exact removal, and sorting/grouping/orphans/navigation/clamping. Distinct agent and exec cases remain.
- Screen tests discard cache-pointer implementation assertions; they check displayed navigation order, full exact invocation IDs with shared prefixes, orphan rendering, finished status, narrow viewport highlight, removal, and reserved registration/deduplication.
- Event-loop tests reuse existing correction setup, combine duplicate rejection coverage while retaining draft recovery/once-only receipt/retry assertions, and exercise Watch-key actions as transitions including search gating.
- Distinct highlight-versus-Enter, passive selection, inline-stream retention and replay, exact execution matching, input lease/release, late receipts and identity migration coverage remains. No transport/input behavior was changed.

## Net source reduction

Against HEAD, across tui/{app,mod,screen,widgets}.rs:

| Region | Before | After | Net |
|---|---:|---:|---:|
| Production | 9,651 | 9,586 | −65 |
| Tests | 7,925 | 7,680 | −245 |
| Total | 17,576 | 17,266 | −310 |

Regions split at the actual trailing `#[cfg(test)] mod tests` / `mod attachment_tests`, not earlier test-only module declarations. Counts include comments and blank lines. There are no file moves or minification. Documentation is excluded.

## Performance decision

See watch-row-performance.md for release-mode baseline/candidate measurements and raw samples. The cache deletion trades a small steady-watch cost (15 µs for 100 rows; 201 µs for 1,000 rows) for less state and faster changing-watch compositions. The latter improved 2–4%; chat stays flat with background row count. Whole-frame steady watch remains about 0.64 ms / 3.62 ms in these fixtures. Existing bounded stream retention and rendering/layout optimizations remain intact. This is a measured tradeoff, not a claim of an unconditional speedup.

## Verification

Passed on the final implementation:

- Focused invocation-order and reserved-session rendering tests during implementation.
- `make check` (format, all-target clippy, cargo check).
- `make test`: 1,870 gremlins tests and 49 landscape tests.
- `make test-cli`: 537 unit tests passed, one pre-existing ignored test, plus eight integration tests passed.
- `make test-bus`: 51 unit tests and five further tests passed.
- Targeted temporary release performance test against HEAD and candidate; removed afterward, with source restored byte-for-byte.
- `git diff --check`.
