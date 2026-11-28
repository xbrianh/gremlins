# Daemon session size audit

## Result: PASS

Original baseline: `95208628ec40062df02c46e8832eed26bfd4cd94` (not current HEAD).
Capture HEAD: `16db30daabf18c68076807b981627a1c868df26d`; target is the filesystem worktree.
All Rust files under both roots are included, including untracked and ignored
files (`persisted.rs` and `rpc.rs` included). Deleted files are absent.

| Scope | Before physical | After physical | Before production | After production |
|---|---:|---:|---:|---:|
| `crates/gremlins-cli/src` | 38,602 | 32,648 | 18,817 | 18,425 |
| `crates/gremlins/src/executor/supervisor` | 18,870 | 19,846 | 8,186 | 8,555 |
| **Total** | **57,472** | **52,494** | **27,003** | **26,980** |

Combined production+test decrease: **4,978** lines
(required >=3,000); production delta: **-23**
(required <0). Test-only: 30,469 -> 25,514
(4,955 fewer). The gate applies across both roots,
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
