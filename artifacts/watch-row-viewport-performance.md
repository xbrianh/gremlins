# Watch viewport formatting: full-compose performance

## Scope and method

Baseline: **only** `crates/gremlins-cli/src/tui/screen.rs` from HEAD `dc4ec00d10778dd3208d9efb5f5d75a760b3e49a` (reviewed implementation). Candidate: its starting working-tree bytes, Git blob `3a9849cc112a127bedf853d1473984ae47ef8a8b`. All other production files stayed at their working-tree versions throughout; this is not a clean-HEAD comparison. Historical `watch-row-performance.md` measures an older baseline and remains unchanged.

Environment: Darwin arm64, Apple M1 Pro, rustc `1.99.0 (b940084d7 2026-09-28)`, Cargo release tests. No parallel benchmark processes; CPU frequency and external load not controlled. Build time excluded.

An identical temporary `#[test] #[ignore]` test, `temporary_watch_viewport_compose_performance`, was inserted into each version's existing screen tests module:

- `LiveArea<TestBackend>`, **160 × 48**, `app.screen = Screen::Runs`, `live.show_runs()`, `app.ensure_watch_selection()` with nonempty-selection assertion. Default reserved session-chat row retained, initial selection unchanged throughout; no inline stream pane.
- **20 runs / 80 executions** and **200 / 800**, four executions per run: implement/review agent stages and build/test exec stages. Long shared-prefix run/invocation identities (`full-run-shared-prefix-{i:04}` / `full-invocation-shared-prefix-{i:04}-{j:02}`), populated definition/project/stage/sub-stage metadata; 75% running, 25% done.
- Each run: 40,000 prompt, 8,000 completion, 2,000 reasoning, 30,000 cached, 1,000 cache-creation tokens; last-turn prompt/cache 4,000/3,000; 12 turns, $0.42 cost.
- **30 warmup frames, seven batches of 400 frames** per population, no reduction. Timed repeated unchanged full `live.compose(black_box(&app)).unwrap()` calls and `black_box(live.backend().buffer())`. Includes layout, row work, render, diff/draw and TestBackend work, not real terminal I/O. Fixture setup, warmup and reporting excluded.

All runs used `make -f .tmpqa/viewport-perf/benchmark.mk <target>`, with this temporary fragment (never `make test` or `make check`):

```make
include Makefile
.PHONY: viewport-benchmark viewport-screen-tests
viewport-benchmark:
	cargo test --release -q -p gremlins-cli temporary_watch_viewport_compose_performance -- --ignored --nocapture --test-threads=1
viewport-screen-tests:
	cargo test --release -q -p gremlins-cli tui::screen::tests:: -- --test-threads=1
```

Order: candidate, baseline, candidate repeat, baseline repeat. The initial baseline was visibly noisy, so it was repeated; all samples are retained below. Main comparison uses the more stable baseline repeat against the first candidate. Candidate repeat corroborates the result.

## Results

Microseconds per full composition, median of seven batch means; brackets are min/max batch means, not frame percentiles.

| Runs / executions | Baseline repeat µs | Candidate µs | Saved µs/frame | Reduction | Candidate repeat µs |
|---|---:|---:|---:|---:|---:|
| 20 / 80 | 640.42 [639.83–654.72] | 476.67 [471.92–478.05] | 163.75 | 25.57% | 491.89 [482.28–519.64] |
| 200 / 800 | 3625.35 [3619.70–3641.62] | 791.15 [788.06–795.00] | 2834.79 | 78.18% | 789.81 [788.69–811.36] |

Initial baseline medians were 678.21 and 4235.20 µs/frame, respectively, with substantially larger ranges. Even the fastest baseline batches were slower than every candidate batch at both populations.

### Actual raw samples

Elapsed **microseconds per 400 frames**, chronological order within each row:

| Version | Runs | Seven batches (µs) |
|---|---:|---|
| Candidate | 20 | 191220, 189817, 191102, 189579, 191175, 190667, 188766 |
| Candidate | 200 | 316478, 316469, 315223, 318001, 316460, 315752, 315716 |
| Baseline | 20 | 271284, 266173, 265637, 269297, 360979, 342757, 377489 |
| Baseline | 200 | 1921602, 2007244, 1813811, 1694078, 1502559, 1477095, 1473268 |
| Candidate repeat | 20 | 200274, 192910, 196754, 207855, 194612, 194832, 197570 |
| Candidate repeat | 200 | 324542, 315648, 315903, 315922, 315976, 316296, 315477 |
| Baseline repeat | 20 | 261887, 257459, 256168, 255948, 256009, 256618, 255930 |
| Baseline repeat | 200 | 1450374, 1447879, 1448252, 1448312, 1456646, 1451842, 1450138 |

## Interpretation and verification

**The viewport change more than recovers the historical ~201 µs/frame steady-watch loss at 200 runs:** this experiment saves about **2835 µs/frame**, with candidate near **0.79 ms/frame** versus reviewed HEAD near **3.63 ms/frame**. This is consistent with formatting only the visible row window instead of all rows. It is not a precise remeasurement against the historical original HEAD: fixture details, revision and surrounding working tree differ. No claim is made about chat, changing rows, scrolling selections, inline streams, real-terminal throughput, or statistical confidence intervals.

Both versions passed the targeted release screen suite through `viewport-screen-tests`: **90 passed, 0 failed**, with only the temporary benchmark ignored. All four benchmark runs passed. No full test/check target was invoked.

Cleanup: temporary source/test, Make fragment, backups and logs removed. Candidate `screen.rs` restored byte-for-byte against its saved copy, matching blob `3a9849cc112a127bedf853d1473984ae47ef8a8b`. Existing tracked-file diff verified unchanged from before the experiment; no other production files edited. This document is the only lasting addition.
