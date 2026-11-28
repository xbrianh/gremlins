Finalize DaemonSession ownership and repair lifecycle regressions

Keep daemon sockets, pending replies, exact input and subscriptions behind
DaemonSession. Separate chat turn ownership from delayed acknowledgments;
reject retired epochs and use typed display-only discontinuity routes.
Make subscription opens cancellable and completion explicit, preserve aggregate
child frames and exact invocation termination, and restore unscoped persisted
tails without inventing sequence coverage. Keep RPC correlation in supervisor,
not the generic bus writer. Report bounded event loss without blocking replies
or cancelling partial JSON reads. Preserve input enqueue order and replace only
failed bindings without retrying accepted commands. Centralize startup policy.

Original baseline: 95208628ec40062df02c46e8832eed26bfd4cd94
Capture HEAD: 16db30daabf18c68076807b981627a1c868df26d (filesystem target includes untracked Rust files).
Combined physical: 57,472 -> 52,494 (4,978 fewer).
Production: 27,003 -> 26,980 (delta -23).
Test-only: 30,469 -> 25,514.
PASS: combined decrease >=3,000 and production delta <0.

Retain cfg(test) history wrapper only as an empty-tail adapter into production;
there is no duplicate replay algorithm or production transport owner.

Reproduce after follow-on edits:
python3 docs/refresh-daemon-session-artifacts.py

Validation here: measurement self-tests and final-tree size audit only.
No make check/test or Rust suite run claimed. See docs/daemon-session-size.md
and docs/daemon-session-measurements for scope, hashes and exclusion spans.
