#!/usr/bin/env python3
"""detest: find Rust tests that overlap or state nothing, as evidence for a human judgement.

Builds the tests with llvm-cov instrumentation and takes each test's location from the compiled
coverage mapping. Runs every test in scope alone, records the production lines each reaches,
groups tests whose coverage another test contains, and scans test code for checks that text is
absent. Writes report.md and report.json under target/detest/<commit>/ and prints the
report path. Coverage is cached by working-tree inputs, packages, filter and timeout.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))

import coverage  # noqa: E402
import derived  # noqa: E402
import locations  # noqa: E402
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
    build_dir = ws.root / "target" / "detest" / "build"
    tools = coverage.tools()
    binaries, objects = coverage.build(ws, args.package, build_dir)
    ws.locate(locations.read(binaries, tools, out / "locate"))
    results = None if args.negatives_only else _coverage(ws, args, out, binaries, objects, tools)
    pattern = re.compile(args.filter) if args.filter else None
    selected = set(results) if results is not None else {
        test for fn in ws.test_fns() for test in fn.ids
        if (not args.package or test.split('/', 1)[0] in args.package)
        and (pattern is None or pattern.search(test.split('::', 1)[1]))
    }
    found = negatives.scan(ws, args.package, selected, name_filter=bool(args.filter))
    flags = {test: flags for test, flags in derived.flags(ws).items() if test in selected}
    analysis = None if results is None else overlap.analyse(_passing(results), ws.test_details())
    print(report.write(ws, out, scope, found, flags, results, analysis,
                       unused.scan(ws, args.package)))


def _args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("-p", "--package", action="append", default=[], help="cargo package (repeatable)")
    ap.add_argument("--filter", help="regex on libtest names, e.g. '^executor::'")
    ap.add_argument("-j", "--jobs", type=int, default=os.cpu_count() or 4)
    ap.add_argument("--timeout", type=int, default=300, help="seconds per test")
    ap.add_argument("--negatives-only", action="store_true",
                    help="build and locate tests but run none: static scan only")
    return ap.parse_args()


def _revision(root: Path) -> str:
    """Hash tracked and nonignored untracked paths and their working-tree bytes."""
    paths = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=root, capture_output=True, check=True,
    ).stdout.split(b"\0")
    digest = hashlib.sha256()

    def frame(value: bytes) -> None:
        digest.update(len(value).to_bytes(8, "big"))
        digest.update(value)

    for name in sorted(set(paths) - {b""}):
        frame(name)
        path = root / os.fsdecode(name)
        try:
            mode = path.lstat().st_mode
        except FileNotFoundError:
            frame(b"missing")
            continue
        if stat.S_ISLNK(mode):
            frame(b"symlink")
            frame(os.fsencode(os.readlink(path)))
        elif stat.S_ISREG(mode):
            frame(b"executable" if mode & 0o111 else b"file")
            frame(path.read_bytes())
        else:
            frame(b"directory")
    return digest.hexdigest()[:12]


def _coverage(ws: Workspace, args, out: Path, binaries, objects, tools) -> dict:
    identity = json.dumps({"packages": sorted(set(args.package)), "filter": args.filter,
                           "timeout": args.timeout}, sort_keys=True).encode()
    cache = out / f"coverage-{hashlib.sha256(identity).hexdigest()[:12]}.json"
    shared = ws.root / "target" / "detest"
    shared.mkdir(parents=True, exist_ok=True)
    with (shared / "coverage.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if cache.exists():
            coverage.log(f"reusing {cache}")
            return json.loads(cache.read_text())
        results = coverage.collect(ws, binaries, objects, tools, args.filter, args.jobs,
                                   args.timeout, shared / "build", out / "raw")
        cache.write_text(json.dumps(results))
        return results


def _passing(results: dict) -> dict[str, frozenset[str]]:
    return {t: frozenset(r["lines"]) for t, r in results.items()
            if r["status"] == "pass" and r["lines"] is not None}


if __name__ == "__main__":
    main()
