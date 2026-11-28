#!/usr/bin/env python3
"""Refresh inventories, gate, size documentation and commit message; no Rust checks."""
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
subprocess.run([sys.executable, str(ROOT / 'docs/measure-daemon-session.py'), '--self-test'], check=True)
run = subprocess.run([sys.executable, str(ROOT / 'docs/measure-daemon-session.py'), '--write'], cwd=ROOT)
if run.returncode not in (0, 1):
    sys.exit(run.returncode)
r = json.loads((ROOT / 'docs/daemon-session-measurements/report.json').read_text())
b, a = r['totals']['before'], r['totals']['after']
f = lambda n: f'{n:,}'
status = 'PASS' if r['passed'] else 'FAIL'
rows = []
for root, counts in r['by_root'].items():
    old, new = counts['before'], counts['after']
    rows.append(f"| `{root}` | {f(old['raw'])} | {f(new['raw'])} | {f(old['production'])} | {f(new['production'])} |")
rows.append(f"| **Total** | **{f(b['raw'])}** | **{f(a['raw'])}** | **{f(b['production'])}** | **{f(a['production'])}** |")
report = f'''# Daemon session size audit

## Result: {status}

Original baseline: `{r['baseline_commit']}` (not current HEAD).
Capture HEAD: `{r['head']}`; target is the filesystem worktree.
All Rust files under both roots are included, including untracked and ignored
files (`persisted.rs` and `rpc.rs` included). Deleted files are absent.

| Scope | Before physical | After physical | Before production | After production |
|---|---:|---:|---:|---:|
''' + '\n'.join(rows) + f'''

Combined production+test decrease: **{f(r['combined_decrease'])}** lines
(required >=3,000); production delta: **{f(r['production_delta'])}**
(required <0). Test-only: {f(b['test'])} -> {f(a['test'])}
({f(b['test'] - a['test'])} fewer). The gate applies across both roots,
not individually. There is no 3,000-line production-only requirement.
These values supersede the earlier snapshot, not carried-forward measurements.
Small follow-on edits require recapture; hashes identify the measured bytes.

## Reproduce after any follow-on fixes

From the repository root, Python 3.9+ and Git only:

```sh
python3 docs/refresh-daemon-session-artifacts.py
```

This runs the lexical measurement self-tests, regenerates the inventories and
JSON, then refreshes this document and `COMMIT_MESSAGE.md`. Exit 0 means both
gates pass; exit 1 means a failed gate (documents still refresh); invalid inputs
abort. No `make check`, `make test`, or Rust test suite is invoked or claimed.
For measurement only: `python3 docs/measure-daemon-session.py --write`.
Omit `--write` for read-only measurement. The original baseline is pinned by
default; `--baseline COMMIT` requires a matching `--baseline-artifact PATH`.

## Original methodology preserved

The original `daemon-before-lines.txt` survives unchanged as
`docs/daemon-session-measurements/before.txt`. Its per-file LF counts and total
are validated against the original baseline commit, not a newer implementation
commit or the index. `after.txt` is the sorted filesystem inventory;
`report.json` records baseline/current HEAD, roots, baseline artifact hash,
per-file hashes, raw/production/test totals, exclusion spans and gate status.
The script checks source bytes and HEAD again before writing to reject changes
during capture. Edits after capture require rerunning the command above.

Physical lines are LF bytes (`wc -l`); missing final newlines fail explicitly.
Blank lines/comments count. Production subtracts the union of test-only spans:
whole `tests/` files; literal inline/inner `cfg(test)` items (including stacked
attributes); and recursively resolved external test modules, including helpers
whose filenames do not contain `test`. Ordinary module paths, nested inline
modules and literal `#[path]` resolve within the measured roots. Unresolved or
ambiguous test module edges fail closed. Shared production/test lines are
excluded in full. The lexer handles strings, raw/byte/C strings, characters,
lifetimes and nested comments without treating their delimiters as Rust braces.

This is a lexical audit, not rustc: equivalent cfg expressions, macro expansion,
`include!` discovery and feature evaluation are not covered. Exclusion spans and
hashes remain inspectable in JSON. CLI integration tests outside `src`, bus and
other core changes, docs and scripts are outside the original roots and receive
no size credit. Moving RPC policy into supervisor is counted there; new files
are not silently omitted. Self-tests cover lexical cases, module closure,
malformed input and the exact gate boundaries.

## Retained test wrapper

`attachment.rs::write_watch_history` remains `#[cfg(test)]`: it supplies an empty
tail list to the production `write_watch_history_with_tails` implementation so
existing focused history tests use the same algorithm without unrelated disk
setup. It owns no transport, replay state or alternative production path and is
excluded as test-only by this audit. Production calls the tails-aware function
directly. `spawn.rs` now only chooses startup policy and returns DaemonSession;
it no longer owns a parallel connection/bootstrap implementation.
'''
(ROOT / 'docs/daemon-session-size.md').write_text(report)
commit = f'''Finalize DaemonSession ownership and repair lifecycle regressions

Keep daemon sockets, pending replies, exact input and subscriptions behind
DaemonSession. Separate chat turn ownership from delayed acknowledgments;
reject retired epochs and use typed display-only discontinuity routes.
Make subscription opens cancellable and completion explicit, preserve aggregate
child frames and exact invocation termination, and restore unscoped persisted
tails without inventing sequence coverage. Keep RPC correlation in supervisor,
not the generic bus writer. Report bounded event loss without blocking replies
or cancelling partial JSON reads. Preserve input enqueue order and replace only
failed bindings without retrying accepted commands. Centralize startup policy.

Original baseline: {r['baseline_commit']}
Capture HEAD: {r['head']} (filesystem target includes untracked Rust files).
Combined physical: {f(b['raw'])} -> {f(a['raw'])} ({f(r['combined_decrease'])} fewer).
Production: {f(b['production'])} -> {f(a['production'])} (delta {f(r['production_delta'])}).
Test-only: {f(b['test'])} -> {f(a['test'])}.
{status}: combined decrease >=3,000 and production delta <0.

Retain cfg(test) history wrapper only as an empty-tail adapter into production;
there is no duplicate replay algorithm or production transport owner.

Reproduce after follow-on edits:
python3 docs/refresh-daemon-session-artifacts.py

Validation here: measurement self-tests and final-tree size audit only.
No make check/test or Rust suite run claimed. See docs/daemon-session-size.md
and docs/daemon-session-measurements for scope, hashes and exclusion spans.
'''
(ROOT / 'COMMIT_MESSAGE.md').write_text(commit)
sys.exit(run.returncode)
