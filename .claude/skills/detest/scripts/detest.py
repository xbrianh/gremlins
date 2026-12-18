#!/usr/bin/env python3
"""detest: find Rust tests that overlap or state nothing, as evidence for a human judgement.

Runs every test in scope alone with llvm-cov instrumentation, records the production lines each
reaches, groups tests whose coverage another test contains, and scans test code for checks that
text is absent. Writes report.md and report.json under target/detest/<commit>/ and prints the
report path. Coverage is cached per commit and scope.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))

import coverage  # noqa: E402
import derived  # noqa: E402
import negatives  # noqa: E402
import overlap  # noqa: E402
import report  # noqa: E402
import unused  # noqa: E402
from workspace import Workspace  # noqa: E402


def main() -> None:
    args = _args()
    ws = Workspace(Path.cwd())
    unknown = set(args.package) - set(ws.packages)
    if unknown:
        sys.exit(f"unknown package(s): {', '.join(sorted(unknown))}")
    scope = "+".join(sorted(args.package)) or "workspace"
    if args.filter:
        scope += f" /{args.filter}/"
    out = ws.root / "target" / "detest" / _revision(ws.root)
    out.mkdir(parents=True, exist_ok=True)
    found = negatives.scan(ws, args.package)
    results = None if args.negatives_only else _coverage(ws, args, out, scope)
    analysis = None if results is None else overlap.analyse(_passing(results), ws.test_details())
    print(report.write(ws, out, scope, found, derived.flags(ws), results, analysis,
                       unused.scan(ws, args.package)))


def _args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("-p", "--package", action="append", default=[], help="cargo package (repeatable)")
    ap.add_argument("--filter", help="regex on libtest names, e.g. '^executor::'")
    ap.add_argument("-j", "--jobs", type=int, default=os.cpu_count() or 4)
    ap.add_argument("--timeout", type=int, default=300, help="seconds per test")
    ap.add_argument("--negatives-only", action="store_true", help="skip coverage; static scan only")
    return ap.parse_args()


def _revision(root: Path) -> str:
    """Names the content of the build inputs, so commits that change no Rust reuse coverage."""
    def git(*cmd: str) -> str:
        return subprocess.run(["git", *cmd], cwd=root, capture_output=True, text=True, check=True).stdout
    inputs = ["*.rs", "*Cargo.toml", "Cargo.lock"]
    untracked = git("ls-files", "--others", "--exclude-standard", "--", *inputs).split()
    state = git("ls-files", "-s", "--", *inputs) + git("diff", "--", *inputs)
    state += "".join(f"{name}\0{(root / name).read_text(errors='replace')}" for name in untracked)
    return hashlib.sha1(state.encode()).hexdigest()[:12]


def _coverage(ws: Workspace, args, out: Path, scope: str) -> dict:
    cache = out / f"coverage-{hashlib.sha1(scope.encode()).hexdigest()[:8]}.json"
    if cache.exists():
        coverage.log(f"reusing {cache}")
        return json.loads(cache.read_text())
    results = coverage.collect(ws, args.package, args.filter, args.jobs, args.timeout,
                               ws.root / "target" / "detest" / "build", out / "raw")
    cache.write_text(json.dumps(results))
    return results


def _passing(results: dict) -> dict[str, frozenset[str]]:
    return {t: frozenset(r["lines"]) for t, r in results.items() if r["status"] == "pass"}


if __name__ == "__main__":
    main()
