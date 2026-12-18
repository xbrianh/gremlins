"""The cargo workspace as detest sees it: targets, module tree, test code and test functions."""

from __future__ import annotations

import json
import re
import subprocess
from collections import defaultdict
from dataclasses import dataclass, field
from functools import cached_property
from pathlib import Path

from rustsrc import Source, item_end, matching, split_top_level

MOD_DECL = re.compile(r"((?:#\[[^\]]*\]\s*)*)(?:pub(?:\([^)]*\))?\s+)?mod\s+((?:r#)?\w+)\s*;")
INLINE_MOD = re.compile(r"\bmod\s+(\w+)\s*\{")
CFG_TEST = re.compile(r"#\[\s*cfg\s*\(([^\]]*)\)\s*\]")
TEST_ATTR = re.compile(r"#\[\s*(?:\w+::)*test\b[^\]]*\]")
PATH_ATTR = re.compile(r'path\s*=\s*"')
FN_NAME = re.compile(r"\bfn\s+(\w+)")
TEST_TARGET_KINDS = {"test", "bench", "example"}


@dataclass(frozen=True)
class Target:
    package: str
    kind: str
    name: str
    src_path: Path
    manifest_dir: Path

    def test_id(self, libtest_name: str) -> str:
        return f"{self.package}/{self.kind}:{self.name}::{libtest_name}"


@dataclass
class TestFn:
    path: Path
    line: int
    name: str
    body: tuple[int, int]
    ids: list[str] = field(default_factory=list)


class Workspace:
    def __init__(self, cwd: Path):
        meta = json.loads(_run(["cargo", "metadata", "--no-deps", "--format-version", "1"], cwd))
        self.root = Path(meta["workspace_root"])
        self.packages = {p["name"]: Path(p["manifest_path"]).parent for p in meta["packages"]}
        self.targets = [_target(p, t) for p in meta["packages"] for t in p["targets"]]
        self.target_by_root = {t.src_path: t for t in self.targets}
        self.sources = {p: Source(p, p.read_text(errors="replace")) for p in self._rust_files()}
        self.children = {p: list(_module_decls(src, self._is_root(p))) for p, src in self.sources.items()}

    def rel(self, path: Path) -> str:
        return str(path.relative_to(self.root))

    def _rust_files(self) -> list[Path]:
        out = _run(["git", "ls-files", "-co", "--exclude-standard", "--", "*.rs"], self.root)
        return [p.resolve() for p in (self.root / l for l in out.splitlines()) if p.is_file()]

    def _is_root(self, path: Path) -> bool:
        return path in self.target_by_root

    @cached_property
    def test_files(self) -> set[Path]:
        seeds = {t.src_path for t in self.targets if t.kind in TEST_TARGET_KINDS}
        seeds |= {child for decls in self.children.values() for _, child, is_test in decls if is_test}
        production_roots = {t.src_path for t in self.targets if t.kind in {"lib", "bin"}}
        production_files = self._descendants(production_roots, include_tests=False)
        return self._descendants(seeds) - production_files

    def _descendants(self, seeds: set[Path], *, include_tests: bool = True) -> set[Path]:
        found, stack = set(), list(seeds)
        while stack:
            path = stack.pop()
            if path in found:
                continue
            found.add(path)
            stack.extend(child for _, child, is_test in self.children.get(path, [])
                         if include_tests or not is_test)
        return found

    @cached_property
    def module_paths(self) -> dict[Path, list[tuple[Path, list[str]]]]:
        paths: dict[Path, list[tuple[Path, list[str]]]] = defaultdict(list)
        for root in self.target_by_root:
            self._walk_modules(paths, root, root, [])
        while adopted := self._adopt_orphans(paths):
            for path, parent, name in adopted:
                for root, mods in list(paths[parent]):
                    self._walk_modules(paths, path, root, mods + [name])
        return paths

    def _walk_modules(self, paths, start: Path, root: Path, mods: list[str]) -> None:
        stack = [(start, mods)]
        while stack:
            path, mods = stack.pop()
            if any(r == root for r, _ in paths[path]):
                continue
            paths[path].append((root, mods))
            stack.extend((child, mods + names) for names, child, _ in self.children.get(path, []))

    def _adopt_orphans(self, paths) -> list[tuple[Path, Path, str]]:
        """Files declared where we can't see it (e.g. by a macro) take their module from the file system."""
        adopted = []
        for path in self.sources:
            if paths.get(path) or path in self.target_by_root:
                continue
            name = path.parent.name if path.name == "mod.rs" else path.stem
            folder = path.parent.parent if path.name == "mod.rs" else path.parent
            parent = next((p for p in _parent_candidates(folder) if paths.get(p)), None)
            if parent is not None:
                adopted.append((path, parent, name))
        return adopted

    def test_lines(self, path: Path) -> set[int]:
        return self._test_lines[path] if path in self._test_lines else set()

    @cached_property
    def _test_lines(self) -> dict[Path, set[int]]:
        return {p: _test_regions(src, p in self.test_files) for p, src in self.sources.items()}

    def is_test_code(self, path: Path, line: int) -> bool:
        return line in self.test_lines(path)

    def test_fns(self) -> list[TestFn]:
        fns = [fn for src in self.sources.values() for fn in _find_test_fns(src)]
        for fn in fns:
            fn.ids = self._ids_for(fn)
        return fns

    def test_details(self) -> dict[str, dict]:
        return {i: {"file": self.rel(fn.path), "line": fn.line,
                    "body_lines": len(self.sources[fn.path].lines_between(*fn.body))}
                for fn in self.test_fns() for i in fn.ids}

    def _ids_for(self, fn: TestFn) -> list[str]:
        chain = _inline_mod_chain(self.sources[fn.path], fn.body[0])
        return [
            self.target_by_root[root].test_id("::".join(mods + chain + [fn.name]))
            for root, mods in self.module_paths.get(fn.path, [])
        ]


def _run(cmd: list[str], cwd: Path) -> str:
    return subprocess.run(cmd, cwd=cwd, check=True, capture_output=True, text=True).stdout


def _target(package: dict, target: dict) -> Target:
    kind = target["kind"][0]
    kind = "lib" if kind in {"rlib", "dylib", "cdylib", "staticlib", "proc-macro"} else kind
    return Target(package["name"], kind, target["name"], Path(target["src_path"]).resolve(),
                  Path(package["manifest_path"]).parent)


def _parent_candidates(folder: Path) -> list[Path]:
    return [folder / "mod.rs", folder.with_suffix(".rs"), folder / "lib.rs", folder / "main.rs"]


def _module_decls(src: Source, is_root: bool):
    """Yields (module segments, file, is test) for each out-of-line `mod` declaration."""
    base = src.path.parent if is_root or src.path.name == "mod.rs" else src.path.parent / src.path.stem
    test_lines = _test_regions(src, False)
    for m in MOD_DECL.finditer(src.masked):
        chain = _inline_mod_chain(src, m.start())
        child = _resolve_child(src, m, base, chain)
        if child is not None:
            is_test = src.line_of(m.start(2)) in test_lines
            yield chain + [m.group(2)], child, is_test


def _resolve_child(src: Source, m: re.Match, base: Path, chain: list[str]) -> Path | None:
    folder = base.joinpath(*(c.removeprefix("r#") for c in chain))
    if p := PATH_ATTR.search(m.group(1)):
        literal = src.literals.get(m.start(1) + p.end() - 1)
        relative_to = folder if chain else src.path.parent
        return (relative_to / literal.value).resolve() if literal else None
    name = m.group(2).removeprefix("r#")
    for candidate in (folder / f"{name}.rs", folder / name / "mod.rs"):
        if candidate.is_file():
            return candidate
    return None


def _test_cfg(predicate: str) -> bool:
    """Only an explicit top-level test requirement makes code test-only."""
    predicate = predicate.strip()
    if predicate == "test":
        return True
    call = re.fullmatch(r"all\s*\((.*)\)", predicate, re.DOTALL)
    if call is None:
        return False
    opening = predicate.index("(")
    if matching(predicate, opening) != len(predicate) - 1:
        return False
    args = split_top_level(predicate, opening + 1, len(predicate) - 1, (",",))
    return any(predicate[a:b].strip() == "test" for a, b in args)


def _test_regions(src: Source, whole_file: bool) -> set[int]:
    if whole_file:
        return set(range(1, src.line_count() + 1))
    lines: set[int] = set()
    for pattern in (CFG_TEST, TEST_ATTR):
        for m in pattern.finditer(src.masked):
            if pattern is CFG_TEST and not _test_cfg(m.group(1)):
                continue
            lines.update(src.lines_between(m.start(), item_end(src.masked, m.end())))
    return lines


def _find_test_fns(src: Source) -> list[TestFn]:
    fns = []
    for m in TEST_ATTR.finditer(src.masked):
        name = FN_NAME.search(src.masked, m.end())
        if name is None:
            continue
        open_brace = src.masked.find("{", name.end())
        if open_brace < 0:
            continue
        body = (open_brace, matching(src.masked, open_brace))
        fns.append(TestFn(src.path, src.line_of(name.start()), name.group(1), body))
    return fns


def _inline_mod_chain(src: Source, offset: int) -> list[str]:
    chain = []
    for m in INLINE_MOD.finditer(src.masked, 0, offset):
        if matching(src.masked, m.end() - 1) > offset:
            chain.append(m.group(1))
    return chain
