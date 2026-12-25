"""Where the compiler put each function: read from every test binary's coverage mapping.

The mapping names each function by its mangled path and gives the source lines its code came from,
so `#[path]`, inline modules and macros are already resolved.
"""

from __future__ import annotations

import json
import os
import subprocess
from collections import defaultdict
from pathlib import Path

# test ids by test name and the file, first and last line of the code compiled for that test alone;
# last is None when every line came from a macro, and first is then unknown (0)
Compiled = dict[tuple[str, Path, int, int | None], list[str]]
CLOSURE = "{closure}"


def read(binaries, tools: dict, work: Path) -> Compiled:
    compiled: Compiled = defaultdict(list)
    for index, binary in enumerate(binaries):
        tests = _listed(binary, work / str(index))
        regions = defaultdict(set)
        for segments, path, region in _regions(binary, tools, work / str(index)):
            while segments[-1] == CLOSURE:
                segments = segments[:-1]
            name = "::".join(segments[1:])
            if name in tests:
                regions[name].add((path, region))
        shared = _shared(regions.values())
        for name, found in regions.items():
            key = (tests[name], *_span(found - shared, found))
            compiled[key].append(binary.target.test_id(tests[name]))
    return dict(compiled)


def _shared(per_test) -> set:
    """Regions compiled into more than one test: a macro's template, not any one test's code."""
    seen, shared = set(), set()
    for found in per_test:
        shared |= seen & found
        seen |= found
    return shared


def _span(own: set, found: set) -> tuple[Path, int, int | None]:
    if not own:
        return (min(p for p, _ in found), 0, None)
    path = min(p for p, _ in own)
    lines = [line for p, region in own if p == path for line in (region[0], region[2])]
    return (path, min(lines), max(lines))


def _listed(binary, work: Path) -> dict[str, str]:
    """Every test the binary lists, ignored ones too, keyed by its name without raw-identifier marks."""
    work.mkdir(parents=True, exist_ok=True)
    for raw in work.glob("*.profraw"):
        raw.unlink()
    env = dict(os.environ, LLVM_PROFILE_FILE=str(work / "%m.profraw"))
    listing = subprocess.run([binary.executable, "--list", "--format", "terse"],
                             cwd=binary.target.manifest_dir, env=env, check=True,
                             capture_output=True, text=True).stdout
    names = [l.removesuffix(": test") for l in listing.splitlines() if l.endswith(": test")]
    return {name.replace("r#", ""): name for name in names}


def _regions(binary, tools: dict, work: Path):
    """Yield (path segments, file, region) for each region of every plainly named function or closure."""
    profile = work / "list.profdata"
    subprocess.run([tools["profdata"], "merge", "-sparse", *map(str, work.glob("*.profraw")),
                    "-o", str(profile)], check=True)
    export = subprocess.run([tools["cov"], "export", "-format=text", "-skip-expansions",
                             f"-instr-profile={profile}", binary.executable],
                            check=True, capture_output=True, text=True).stdout
    for function in json.loads(export)["data"][0]["functions"]:
        segments = demangle(function["name"])
        if segments is None or len(segments) < 2:
            continue
        files = [Path(f).resolve() for f in function["filenames"]]
        for r in function["regions"]:
            yield segments, files[r[5]], tuple(r[:4])


def demangle(symbol: str) -> list[str] | None:
    """Path segments of a plainly named function or closure, crate first; None for impls and generics."""
    start = symbol.find("_R")
    if start < 0:
        return None
    try:
        return _V0(symbol[start + 2:]).path()
    except (IndexError, ValueError):
        return None


class _V0:
    """The part of the v0 mangling grammar that names crate roots, modules, functions and closures."""

    def __init__(self, text: str):
        self.text, self.i = text, 0

    def path(self) -> list[str]:
        tag = self._take()
        if tag == "C":
            return [self._ident()]
        if tag == "B":
            target = self._base62()
            resume, self.i = self.i, target
            found = self.path()
            self.i = resume
            return found
        if tag == "N":
            namespace = self._take()
            if namespace not in "tvC":
                raise ValueError("not a plain path")
            parent = self.path()
            ident = self._ident()
            return parent + [CLOSURE if namespace == "C" else ident]
        raise ValueError("not a plain path")

    def _base62(self) -> int:
        if self.text[self.i] == "_":
            self.i += 1
            return 0
        end = self.text.index("_", self.i)
        digits, self.i = self.text[self.i:end], end + 1
        value = 0
        for d in digits:
            value = value * 62 + "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ".index(d)
        return value + 1

    def _ident(self) -> str:
        if self.text[self.i] == "s":
            self.i += 1
            self._base62()
        if self.text[self.i] == "u":
            raise ValueError("punycode identifier")
        digits = self.i
        while self.text[self.i].isdigit():
            self.i += 1
        length = int(self.text[digits:self.i])
        if self.text[self.i] == "_":
            self.i += 1
        ident = self.text[self.i:self.i + length]
        self.i += length
        return ident

    def _take(self) -> str:
        char = self.text[self.i]
        self.i += 1
        return char
