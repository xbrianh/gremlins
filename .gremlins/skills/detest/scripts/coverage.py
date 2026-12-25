"""Per-test production line coverage: build instrumented, run each test alone, export with llvm-cov."""

from __future__ import annotations

import concurrent.futures as cf
import json
import os
import re
import shutil
import shlex
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

from workspace import Target, Workspace

@dataclass(frozen=True)
class TestBinary:
    target: Target
    executable: str


@dataclass(frozen=True)
class Job:
    binary: TestBinary
    name: str
    index: int


def log(msg: str) -> None:
    print(f"[detest] {msg}", file=sys.stderr, flush=True)


def llvm_tool(name: str) -> str:
    sysroot = subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip()
    host = re.search(r"host: (\S+)", subprocess.check_output(["rustc", "-vV"], text=True)).group(1)
    path = Path(sysroot) / "lib" / "rustlib" / host / "bin" / name
    if not path.exists():
        sys.exit(f"{name} not found; run: rustup component add llvm-tools-preview")
    return str(path)


def tools() -> dict:
    return {"profdata": llvm_tool("llvm-profdata"), "cov": llvm_tool("llvm-cov")}


def collect(ws: Workspace, binaries: list[TestBinary], objects: list[str], tools: dict,
            name_filter: str | None, jobs: int, timeout: int, build_dir: Path,
            work_dir: Path) -> dict[str, dict]:
    ws.test_lines(ws.root)  # settle cached test regions before worker threads read them
    names = [(b, t) for b in binaries for t in list_tests(b) if _wanted(t, name_filter)]
    queue = [Job(b, t, i) for i, (b, t) in enumerate(names)]
    clearing = _env_clearing_tests(ws)
    serial = [j for j in queue if j.binary.target.test_id(j.name) in clearing]
    parallel = [j for j in queue if j not in serial]
    log(f"{len(queue)} tests in {len(binaries)} binaries; running each alone on {jobs} workers,"
        f" {len(serial)} that clear the environment one at a time")
    run = lambda job, orphans=None: run_one(ws, job, objects, tools, timeout, work_dir, orphans)
    with cf.ThreadPoolExecutor(jobs) as pool:
        futures = [pool.submit(run, job) for job in parallel]
        futures.append(pool.submit(lambda: [run(job, build_dir / "orphans") for job in serial]))
        return _gather(futures, len(queue))


def _gather(futures: list, total: int) -> dict[str, dict]:
    results: dict[str, dict] = {}
    for future in cf.as_completed(futures):
        outcome = future.result()
        for test_id, result in outcome if isinstance(outcome, list) else [outcome]:
            results[test_id] = result
        if len(results) % 100 == 0 or len(results) == total:
            log(f"  {len(results)}/{total}")
    return results


def _env_clearing_tests(ws: Workspace) -> set[str]:
    """Tests in files that spawn processes with a cleared environment, losing LLVM_PROFILE_FILE."""
    files = {p for p, src in ws.sources.items() if "env_clear()" in src.masked}
    return {i for fn in ws.test_fns() if fn.path in files for i in fn.ids}


def _wanted(name: str, name_filter: str | None) -> bool:
    return name_filter is None or re.search(name_filter, name) is not None


def build(ws: Workspace, packages: list[str], build_dir: Path) -> tuple[list[TestBinary], list[str]]:
    build_dir.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, CARGO_TARGET_DIR=str(build_dir), RUSTC_WORKSPACE_WRAPPER=str(_wrapper(build_dir)),
               RUSTC_WRAPPER="", LLVM_PROFILE_FILE=str(build_dir / "build-%m.profraw"))
    scope = [a for p in packages for a in ("-p", p)] or ["--workspace"]
    cmd = ["cargo", "test", "--no-run", "--all-features", "--message-format=json", *scope]
    log("building instrumented tests: " + " ".join(cmd))
    proc = subprocess.run(cmd, cwd=ws.root, env=env, stdout=subprocess.PIPE, text=True)
    if proc.returncode != 0:
        sys.exit("cargo test --no-run failed")
    return _artifacts(ws, proc.stdout)


def _wrapper(build_dir: Path) -> Path:
    """rustc wrapper for workspace crates: instrument, and link in a fallback profile path."""
    source, obj = build_dir / "profile-fallback.c", build_dir / "profile-fallback.o"
    source.write_text(f'char __llvm_profile_filename[] = "{build_dir / "orphans" / "%p-%m.profraw"}";\n')
    subprocess.run(["cc", "-c", str(source), "-o", str(obj)], check=True)
    wrapper = build_dir / "rustc-instrument.sh"
    wrapper.write_text(f'#!/bin/sh\nexec "$@" -C instrument-coverage -C link-arg={obj}\n')
    wrapper.chmod(0o755)
    return wrapper


def _artifacts(ws: Workspace, cargo_json: str) -> tuple[list[TestBinary], list[str]]:
    binaries, objects = [], []
    for line in cargo_json.splitlines():
        msg = json.loads(line) if line.startswith("{") else {}
        if msg.get("reason") != "compiler-artifact" or not msg.get("executable"):
            continue
        target = ws.target_by_root.get(Path(msg["target"]["src_path"]).resolve())
        if target is None:
            continue
        if msg["profile"]["test"]:
            binaries.append(TestBinary(target, msg["executable"]))
        else:
            objects.append(msg["executable"])
    return binaries, sorted(set(objects))


def list_tests(binary: TestBinary) -> list[str]:
    def names(*extra: str) -> set[str]:
        cmd = [binary.executable, "--list", "--format", "terse", *extra]
        proc = subprocess.run(cmd, cwd=binary.target.manifest_dir, capture_output=True, text=True)
        if proc.returncode != 0:
            raise RuntimeError(f"test listing failed for {binary.executable}: {shlex.join(cmd)} "
                               f"(exit {proc.returncode})\nstderr:\n{proc.stderr}")
        return {l.removesuffix(": test") for l in proc.stdout.splitlines() if l.endswith(": test")}
    return sorted(names() - names("--ignored"))


def run_one(ws: Workspace, job: Job, objects: list[str], tools: dict, timeout: int,
            work_dir: Path, orphans: Path | None = None) -> tuple[str, dict]:
    work = work_dir / str(job.index)
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    if orphans is not None:
        shutil.rmtree(orphans, ignore_errors=True)
    status = _run_alone(job, work, timeout)
    if orphans is not None:
        for raw in orphans.glob("*.profraw"):
            shutil.move(raw, work / raw.name)
    raws = sorted(work.glob("*.profraw"))
    lines = _covered_lines(ws, job, raws, objects, tools, work) if raws else None
    shutil.rmtree(work, ignore_errors=True)
    return job.binary.target.test_id(job.name), {"status": status, "lines": lines}


def _run_alone(job: Job, work: Path, timeout: int) -> str:
    target = job.binary.target
    env = dict(os.environ, LLVM_PROFILE_FILE=str(work / "%p-%m.profraw"),
               CARGO_MANIFEST_DIR=str(target.manifest_dir), CARGO_PKG_NAME=target.package)
    proc = subprocess.Popen([job.binary.executable, "--exact", job.name, "--test-threads=1", "-q"],
                            cwd=target.manifest_dir, env=env, start_new_session=True,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        status = "pass" if proc.wait(timeout) == 0 else "fail"
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        status = "timeout"
    _reap_group(proc.pid)
    return status


def _reap_group(pgid: int) -> None:
    """Ask leftover children (daemons, detached runs) to exit so they write their profiles."""
    for sig, grace in ((signal.SIGTERM, 3.0), (signal.SIGKILL, 0.0)):
        try:
            os.killpg(pgid, sig)
        except ProcessLookupError:
            return
        deadline = time.monotonic() + grace
        while time.monotonic() < deadline:
            try:
                os.killpg(pgid, 0)
            except ProcessLookupError:
                return
            time.sleep(0.05)


def _covered_lines(ws: Workspace, job: Job, raws: list[Path], objects: list[str], tools: dict,
                   work: Path) -> list[str]:
    profile = work / "merged.profdata"
    subprocess.run([tools["profdata"], "merge", "-sparse", *map(str, raws), "-o", str(profile)], check=True)
    extra = objects if len({r.name.split("-", 1)[1] for r in raws}) > 1 else []
    cmd = [tools["cov"], "export", "-format=lcov", "-skip-functions", f"-instr-profile={profile}",
           job.binary.executable, *(a for o in extra for a in ("-object", o))]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        test_id = job.binary.target.test_id(job.name)
        raise RuntimeError(f"coverage export failed for {test_id} (exit {proc.returncode}): "
                           f"{shlex.join(cmd)}\nstderr:\n{proc.stderr}")
    return sorted(_production_lines(ws, proc.stdout))


def _production_lines(ws: Workspace, lcov: str):
    source = None
    for line in lcov.splitlines():
        if line.startswith("SF:"):
            path = Path(line[3:]).resolve()
            source = path if path in ws.sources else None
        elif source is not None and line.startswith("DA:"):
            number, hits = (int(x) for x in line[3:].split(",")[:2])
            if hits and not ws.is_test_code(source, number):
                yield f"{ws.rel(source)}:{number}"
