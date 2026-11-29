# Watch-row render performance: HEAD vs current

## Scope and environment

Baseline: HEAD `28ca19484e62f0210d1324076b1434409b993f6a` versions of `crates/gremlins-cli/src/tui/{screen,app,widgets}.rs`. Candidate: the working-tree versions of those files. The working-tree `mod.rs` (including its changed tests) was left unchanged throughout. This isolates the requested three-file render comparison, rather than claiming a completely clean HEAD checkout.

Measured locally on Darwin arm64, Apple M1 Pro, rustc `1.99.0 (b940084d7 2026-09-28)`, using Cargo's release test profile. No concurrent benchmark processes. Build time is excluded.

## Method

A temporary ignored unit test, `temporary_watch_row_compose_performance`, was inserted into `screen.rs`'s existing tests module. It used `LiveArea<TestBackend>` at 160 columns × 48 rows and timed repeated **complete `LiveArea::compose` calls**, including layout, widget rendering, buffer diff/draw, and TestBackend work. This is not an isolated row-sort microbenchmark or real terminal I/O measurement.

Fixture:

- 20 runs / 80 invocations, and 200 runs / 800 invocations; four live invocations per run.
- Stable long run/invocation identities; implement/review agent stages and build/test exec stages.
- 75% running and 25% done runs initially; definition/project/stage metadata, token counts, cache counts, turns, and cost populated.
- Watch selection initialized with `ensure_watch_selection`; default session-chat row retained.
- Chat populated with a submitted prompt, reasoning text, a two-line response, model/project metadata, and a draft composer. The same background run/invocation population remained present in chat mode.
- `watch-steady`: repeated unchanged full-screen watch compositions, no inline stream pane.
- `watch-changing`: same view, but run 0001 alternates done/running before each compose, invalidating HEAD's status-dependent watch-row snapshot. The tiny status-string assignment is included in timing. No invocation insertion/removal was simulated.
- `chat`: repeated unchanged chat compositions, no view switching inside the timed region.

Each case warmed up for 30 frames, then recorded seven samples of 400 compositions each (2,800 timed frames per case). `Instant` measured each batch; `black_box` wrapped the app reference and consumed the backend buffer. Fixture construction, warmup, and reporting were outside timing. Reported values are median batch time divided by 400; ranges are min/max batch means, not individual-frame latency percentiles.

All execution used a temporary Make target equivalent to:

```make
include Makefile
.PHONY: benchmark
benchmark:
	cargo test --release -q -p gremlins-cli temporary_watch_row_compose_performance -- --ignored --nocapture --test-threads=1
```

Invocation: `make -f .perf-temp/benchmark.mk benchmark`. The stock `test-cli` target has no test-filter parameter, so this custom Make target targeted only the temporary test.

Measurement order: current, HEAD baseline, current repeat. An initial current attempt exceeded the command timeout after building and partially measuring; it was discarded, and the complete run was repeated. An initial baseline preparation failed compilation due to a temporary patch path mismatch; no timings from that attempt were used. The corrected baseline used HEAD's three source files plus exactly the same temporary test.

## Results

Microseconds per composition; positive delta means current is slower. Delta uses the first complete current run against baseline.

| Runs / invocations | Mode | HEAD median [range] µs | Current median [range] µs | Delta | Current repeat median µs |
|---|---|---:|---:|---:|---:|
| 20 / 80 | Watch steady | 621.35 [620.37–638.94] | 636.03 [635.22–640.81] | +2.36% | 637.42 |
| 20 / 80 | Watch changing | 681.89 [681.69–683.96] | 667.31 [666.68–669.03] | −2.14% | 668.51 |
| 20 / 80 | Chat | 178.62 [178.28–178.91] | 174.03 [173.59–174.53] | −2.57% | 173.88 |
| 200 / 800 | Watch steady | 3420.49 [3418.10–3467.01] | 3621.90 [3617.77–3630.70] | +5.89% | 3630.95 |
| 200 / 800 | Watch changing | 3795.12 [3782.63–4040.50] | 3653.08 [3651.22–3656.11] | −3.74% | 3663.66 |
| 200 / 800 | Chat | 179.57 [178.97–179.74] | 174.04 [173.80–174.14] | −3.08% | 175.19 |

For scale, current steady-watch batches took a median 254.413 ms / 400 frames at 20 runs and 1448.758 ms / 400 frames at 200 runs. Current chat was approximately 0.174 ms/frame at either size.

### Raw samples

Each entry is elapsed microseconds for **400 frames**, in sample order. These preserve the measurements without retaining benchmark infrastructure.

| Version | Runs | Mode | Seven batch times (µs) |
|---|---:|---|---|
| HEAD | 20 | Watch steady | 255574, 248736, 248147, 248538, 250085, 248411, 248509 |
| HEAD | 20 | Watch changing | 273582, 272879, 272676, 272855, 272693, 272711, 272755 |
| HEAD | 20 | Chat | 71548, 71517, 71394, 71422, 71449, 71312, 71564 |
| HEAD | 200 | Watch steady | 1368052, 1373874, 1368228, 1368197, 1367490, 1367241, 1386802 |
| HEAD | 200 | Watch changing | 1518047, 1517957, 1513051, 1516888, 1616199, 1524423, 1523790 |
| HEAD | 200 | Chat | 71896, 71826, 71780, 71740, 71586, 71829, 71840 |
| Current | 20 | Watch steady | 256323, 254853, 255493, 254171, 254398, 254413, 254089 |
| Current | 20 | Watch changing | 266673, 266716, 266903, 267610, 266992, 266922, 266953 |
| Current | 20 | Chat | 69702, 69508, 69662, 69598, 69810, 69435, 69613 |
| Current | 200 | Watch steady | 1448758, 1447846, 1452278, 1450729, 1447107, 1447807, 1449475 |
| Current | 200 | Watch changing | 1462023, 1460523, 1461230, 1461054, 1460488, 1462445, 1461467 |
| Current | 200 | Chat | 69656, 69537, 69621, 69637, 69518, 69557, 69615 |

## Interpretation and limits

This is **not an across-the-board speedup**. Current pays roughly 15 µs/frame more for unchanged watch rows at 20 runs and 201 µs/frame more at 200 runs. That is consistent with replacing HEAD's reusable row snapshot with app-owned ordering rebuilt during composition. When status changes force snapshot rebuilding, current is modestly faster (about 15 and 142 µs/frame respectively).

Chat does not acquire a row-count-dependent cost: its timings stay essentially flat from 20 to 200 runs. The measured ~3% chat advantage is small and should not be treated as a guaranteed improvement: versions were measured sequentially, CPU frequency/load were not pinned, and baseline was not repeated. The repeated current run closely reproduced its watch results (within about 0.3%). No allocation counts, statistical confidence intervals, real-terminal throughput, stream-pane workload, or event-loop latency were measured.

## Cleanup and verification

The temporary test, Make fragment, backups, and logs were removed. No production/test changes from this experiment remain. `screen.rs`'s restored Git blob is `e07ec9e59fa8d0f790154561f501eaa14802ded2`, matching its pre-benchmark working-tree content. `app.rs`, `widgets.rs`, and `mod.rs` were compared byte-for-byte with their pre-benchmark backups. The only lasting addition from this experiment is this document. The parent's already-passing check/test/test-cli/test-bus runs were not rerun as full suites here; the targeted release benchmark test passed for baseline and both complete current runs.
