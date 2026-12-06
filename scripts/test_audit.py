#!/usr/bin/env python3
"""Test audit: per-test coverage, redundancy analysis, and mutation testing.

Phases (each can be run on its own; later phases reuse earlier output):
  coverage   build instrumented test binaries, run every test in isolation,
             record the set of production lines each test executes
  redundancy find tests whose coverage is identical to / a subset of another
             test's, near-duplicates, and tests a greedy minimal cover drops
  mutants    run cargo-mutants and report missed mutants plus tests that only
             touch code where no mutant is ever caught (worthless tests)

Output lands in target/test-audit/. Requires rustup component
llvm-tools-preview and (for the mutants phase) cargo-mutants.
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import json
import os
import re
import shutil
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "target" / "test-audit"
COV_TARGET = ROOT / "target" / "test-audit-build"
COVERAGE_JSON = OUT / "coverage.json"


def log(msg: str) -> None:
    print(f"[test-audit] {msg}", file=sys.stderr, flush=True)


# ---------------------------------------------------------------- tooling

def llvm_tool(name: str) -> str:
    sysroot = subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip()
    host = re.search(r"host: (\S+)", subprocess.check_output(["rustc", "-vV"], text=True)).group(1)
    path = Path(sysroot) / "lib" / "rustlib" / host / "bin" / name
    if not path.exists():
        sys.exit(f"{name} not found; run: rustup component add llvm-tools-preview")
    return str(path)


# ---------------------------------------------------------------- coverage

def build_test_binaries(packages: list[str]) -> list[str]:
    env = dict(os.environ)
    env["RUSTFLAGS"] = env.get("RUSTFLAGS", "") + " -C instrument-coverage"
    env["CARGO_TARGET_DIR"] = str(COV_TARGET)
    env["RUSTC_WRAPPER"] = ""
    env["LLVM_PROFILE_FILE"] = str(OUT / "build-%m.profraw")  # build scripts
    pkg_args = [a for p in packages for a in ("-p", p)] or ["--workspace"]
    cmd = ["cargo", "test", "--no-run", "--message-format=json", *pkg_args]
    log("building instrumented test binaries: " + " ".join(cmd))
    proc = subprocess.run(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, text=True)
    if proc.returncode != 0:
        sys.exit("cargo test --no-run failed")
    bins = []
    for line in proc.stdout.splitlines():
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        if msg.get("reason") == "compiler-artifact" and msg.get("profile", {}).get("test") and msg.get("executable"):
            bins.append(msg["executable"])
    return sorted(set(bins))


def list_tests(binary: str) -> list[str]:
    def run(*extra: str) -> set[str]:
        out = subprocess.run([binary, "--list", "--format", "terse", *extra],
                             cwd=ROOT, capture_output=True, text=True).stdout
        return {l[: -len(": test")] for l in out.splitlines() if l.endswith(": test")}
    return sorted(run() - run("--ignored"))


def test_region_lines(path: Path, cache: dict) -> set[int]:
    """Lines inside `#[cfg(test)]` modules / `*_tests.rs` files: test code, not production code."""
    if path in cache:
        return cache[path]
    excluded: set[int] = set()
    try:
        lines = path.read_text(errors="replace").splitlines()
    except OSError:
        cache[path] = excluded
        return excluded
    if path.name.endswith("_tests.rs") or path.name == "tests.rs" or "/tests/" in str(path):
        excluded = set(range(1, len(lines) + 1))
    else:
        i = 0
        while i < len(lines):
            if re.match(r"\s*#\[cfg\(test\)\]", lines[i]):
                depth, started, j = 0, False, i
                while j < len(lines):
                    depth += lines[j].count("{") - lines[j].count("}")
                    started = started or "{" in lines[j]
                    excluded.add(j + 1)
                    if (started and depth <= 0) or (not started and lines[j].rstrip().endswith(";")):
                        break
                    j += 1
                i = j
            i += 1
    cache[path] = excluded
    return excluded


def run_one(binary: str, test: str, idx: int, tools: dict, timeout: int) -> tuple[str, list[str] | None, str]:
    work = OUT / "raw" / str(idx)
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    env = dict(os.environ, LLVM_PROFILE_FILE=str(work / "%p-%m.profraw"))
    try:
        r = subprocess.run([binary, "--exact", test, "--test-threads=1", "-q"],
                           cwd=ROOT, env=env, capture_output=True, timeout=timeout)
        status = "pass" if r.returncode == 0 else "fail"
    except subprocess.TimeoutExpired:
        status = "timeout"
    raws = list(work.glob("*.profraw"))
    if not raws:
        return test, None, status
    prof = work / "merged.profdata"
    subprocess.run([tools["profdata"], "merge", "-sparse", *map(str, raws), "-o", str(prof)], check=True)
    lcov = subprocess.run(
        [tools["cov"], "export", "-format=lcov", "-skip-functions", f"-instr-profile={prof}", binary,
         r"-ignore-filename-regex=(\.cargo|\.cargo-home|rustc|/target/)"],
        capture_output=True, text=True).stdout
    shutil.rmtree(work, ignore_errors=True)
    covered, sf = [], None
    for line in lcov.splitlines():
        if line.startswith("SF:"):
            sf = line[3:]
        elif line.startswith("DA:") and sf:
            ln, hits = line[3:].split(",")[:2]
            if int(hits) > 0:
                covered.append(f"{sf}:{ln}")
    return test, covered, status


def phase_coverage(args) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    tools = {"profdata": llvm_tool("llvm-profdata"), "cov": llvm_tool("llvm-cov")}
    bins = build_test_binaries(args.package)
    jobs = []
    for b in bins:
        crate = Path(b).name.rsplit("-", 1)[0]
        for t in list_tests(b):
            if args.filter and not re.search(args.filter, t):
                continue
            jobs.append((b, crate, t))
    log(f"{len(jobs)} tests across {len(bins)} binaries; running each in isolation with {args.jobs} workers")

    region_cache: dict = {}
    results: dict[str, dict] = {}
    with cf.ThreadPoolExecutor(args.jobs) as pool:
        futs = {pool.submit(run_one, b, t, i, tools, args.timeout): (b, crate, t)
                for i, (b, crate, t) in enumerate(jobs)}
        for n, fut in enumerate(cf.as_completed(futs), 1):
            _, crate, t = futs[fut]
            test, covered, status = fut.result()
            prod = []
            for key in covered or []:
                f, ln = key.rsplit(":", 1)
                p = Path(f)
                if ROOT not in p.parents:
                    continue
                if int(ln) in test_region_lines(p, region_cache):
                    continue
                prod.append(f"{p.relative_to(ROOT)}:{ln}")
            results[f"{crate}::{test}"] = {"status": status, "lines": sorted(prod)}
            if n % 100 == 0 or n == len(jobs):
                log(f"  {n}/{len(jobs)}")
    COVERAGE_JSON.write_text(json.dumps(results))
    failed = [k for k, v in results.items() if v["status"] != "pass"]
    log(f"wrote {COVERAGE_JSON} ({len(failed)} tests did not pass in isolation)")


# ---------------------------------------------------------------- redundancy

def load_coverage() -> dict[str, frozenset]:
    if not COVERAGE_JSON.exists():
        sys.exit(f"{COVERAGE_JSON} missing; run the coverage phase first")
    data = json.loads(COVERAGE_JSON.read_text())
    return {k: frozenset(v["lines"]) for k, v in data.items() if v["status"] == "pass"}


def phase_redundancy(args) -> dict:
    cov = load_coverage()
    index: dict[str, set[str]] = defaultdict(set)
    for t, lines in cov.items():
        for l in lines:
            index[l].add(t)

    empty = sorted(t for t, s in cov.items() if not s)

    # identical coverage groups
    groups: dict[frozenset, list[str]] = defaultdict(list)
    for t, s in cov.items():
        if s:
            groups[s].append(t)
    identical = sorted((sorted(g) for g in groups.values() if len(g) > 1), key=len, reverse=True)

    # strict subsets + near duplicates; candidates must contain A's rarest line
    subsets, near = [], []
    for a, sa in cov.items():
        if not sa:
            continue
        rare = min(sa, key=lambda l: len(index[l]))
        best_super = None
        for b in index[rare]:
            if b == a:
                continue
            sb = cov[b]
            if sa < sb and (best_super is None or len(sb) < len(cov[best_super])):
                best_super = b
            if a < b and sa != sb:
                j = len(sa & sb) / len(sa | sb)
                if j >= args.jaccard:
                    near.append((round(j, 3), a, b))
        if best_super:
            subsets.append((a, best_super, len(sa), len(cov[best_super])))
    near.sort(reverse=True)

    # greedy minimal cover
    universe = set().union(*cov.values()) if cov else set()
    remaining, chosen = set(universe), []
    pool = {t: set(s) for t, s in cov.items() if s}
    while remaining:
        t = max(pool, key=lambda k: len(pool[k] & remaining))
        gain = pool[t] & remaining
        if not gain:
            break
        chosen.append(t)
        remaining -= gain
        del pool[t]
    unneeded = sorted(set(cov) - set(chosen) - set(empty))

    report = {
        "tests": len(cov), "production_lines_covered": len(universe),
        "no_production_coverage": empty,
        "identical_coverage_groups": identical,
        "subset_of_another": [{"test": a, "superset": b, "lines": la, "superset_lines": lb}
                              for a, b, la, lb in sorted(subsets)],
        "near_duplicates": [{"jaccard": j, "a": a, "b": b} for j, a, b in near],
        "minimal_cover_size": len(chosen),
        "not_in_minimal_cover": unneeded,
    }
    (OUT / "redundancy.json").write_text(json.dumps(report, indent=2))
    redundant_dupes = sum(len(g) - 1 for g in identical)
    print(f"\n== Redundancy ({len(cov)} passing tests, {len(universe)} production lines) ==")
    print(f"  no production coverage:        {len(empty)}")
    print(f"  identical-coverage groups:     {len(identical)} ({redundant_dupes} redundant tests)")
    print(f"  strict subset of another test: {len(subsets)}")
    print(f"  near-duplicate pairs (J>={args.jaccard}): {len(near)}")
    print(f"  greedy minimal cover:          {len(chosen)} tests ({len(unneeded)} add no unique line coverage)")
    for g in identical[:10]:
        print(f"    identical: {', '.join(g[:4])}{' ...' if len(g) > 4 else ''}")
    print(f"  full detail: {OUT / 'redundancy.json'}")
    return report


# ---------------------------------------------------------------- mutants

def phase_mutants(args) -> None:
    if shutil.which("cargo-mutants") is None:
        sys.exit("cargo-mutants not installed; run: cargo install --locked cargo-mutants")
    mut_out = OUT / "mutants"
    if not args.reuse_mutants:
        cmd = ["cargo", "mutants", "--output", str(mut_out), "--no-shuffle", "-j", str(max(1, args.jobs // 4))]
        cmd += [a for p in args.package for a in ("-p", p)]
        cmd += args.mutants_args
        log("running " + " ".join(cmd) + " (this is slow)")
        subprocess.run(cmd, cwd=ROOT)  # nonzero exit just means mutants were missed
    outcomes_file = mut_out / "mutants.out" / "outcomes.json"
    if not outcomes_file.exists():
        sys.exit(f"{outcomes_file} not found")
    outcomes = json.loads(outcomes_file.read_text())["outcomes"]

    caught_lines, missed_lines, missed = set(), set(), []
    for o in outcomes:
        m = o.get("scenario", {})
        if not isinstance(m, dict) or "Mutant" not in m:
            continue
        m = m["Mutant"]
        span = m.get("span", {})
        f = m.get("file")
        lines = {f"{f}:{l}" for l in range(span.get("start", {}).get("line", 0),
                                          span.get("end", {}).get("line", 0) + 1)}
        summary = o.get("summary")
        if summary == "CaughtMutant":
            caught_lines |= lines
        elif summary == "MissedMutant":
            missed_lines |= lines
            missed.append(m.get("name") or f"{f}:{span.get('start', {}).get('line')}: {m.get('replacement')}")

    worthless = []
    if COVERAGE_JSON.exists():
        for t, lines in load_coverage().items():
            mutated = lines & (caught_lines | missed_lines)
            if mutated and not (lines & caught_lines):
                worthless.append(t)
    worthless.sort()

    report = {"missed_mutants": missed, "tests_that_catch_nothing": worthless}
    (OUT / "mutants.json").write_text(json.dumps(report, indent=2))
    print(f"\n== Mutation testing ==")
    print(f"  missed mutants (code no test verifies): {len(missed)}")
    for m in missed[:20]:
        print(f"    {m}")
    print(f"  tests that only exercise code where every mutant survives: {len(worthless)}")
    for t in worthless[:20]:
        print(f"    {t}")
    print(f"  full detail: {OUT / 'mutants.json'}")


# ---------------------------------------------------------------- main

def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("phases", nargs="*", default=["coverage", "redundancy", "mutants"],
                    choices=["coverage", "redundancy", "mutants"])
    ap.add_argument("-p", "--package", action="append", default=[], help="limit to cargo package (repeatable)")
    ap.add_argument("--filter", help="regex: only run tests whose name matches")
    ap.add_argument("-j", "--jobs", type=int, default=os.cpu_count() or 4)
    ap.add_argument("--timeout", type=int, default=120, help="per-test timeout seconds")
    ap.add_argument("--jaccard", type=float, default=0.9, help="near-duplicate threshold")
    ap.add_argument("--reuse-mutants", action="store_true", help="re-analyze existing mutants output")
    ap.add_argument("--mutants-args", default="", help="extra args for cargo mutants, e.g. '--in-diff x.diff'")
    args = ap.parse_args()
    args.mutants_args = args.mutants_args.split()

    for phase in ("coverage", "redundancy", "mutants"):
        if phase in args.phases:
            {"coverage": phase_coverage, "redundancy": phase_redundancy, "mutants": phase_mutants}[phase](args)


if __name__ == "__main__":
    main()
