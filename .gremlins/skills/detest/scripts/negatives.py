"""Assertions that something does not happen, and where the absent text could come from.

A check that text is absent states a promise only when the test feeds that text in and the
system's job is to keep it out. Each such literal is classed:
  input       the test file (or its package's fixtures) also supplies the text
  production  the text appears in non-test Rust or a file it embeds, so the system could emit it
  absent      the text appears in neither: the check likely guards against history, unless the
              text is built at runtime or comes from a dependency
"""

from __future__ import annotations

import re
import subprocess
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from rustsrc import Source, matching, split_top_level
from workspace import Workspace

FN_NAME = re.compile(r"\bfn\s+(\w+)")
ASSERT = re.compile(r"\b(?:debug_|prop_)?(assert|assert_eq|assert_ne)!\s*\(")
TEXT_CALL = re.compile(r"\.(?:contains|starts_with|ends_with|contains_key)\(\s*[&*]?\s*(?:(\")|(\w+)\s*\))")
FOR_LITERALS = re.compile(r"\bfor\s+(\w+)\s+in\s+&?\[")
NEGATIVE_TAIL = re.compile(r"\.(?:is_none|is_empty)\(\)\s*$")
INCLUDE = re.compile(r'\binclude_(?:str|bytes)!\(\s*"')
FIXTURE_DIRS = {"fixtures", "testdata", "test-data", "test_data"}


@dataclass
class Check:
    path: Path
    line: int
    function: str
    literal: str
    kind: str = ""


@dataclass
class Counts:
    positive: int = 0
    negative: int = 0


def scan(ws: Workspace, packages: list[str], selected_ids: set[str],
         *, name_filter: bool = False) -> dict:
    dirs = [ws.packages[p] for p in packages] or list(ws.packages.values())
    sources = [s for p, s in ws.sources.items() if p in ws.test_files or ws.test_lines(p)]
    sources = [s for s in sources if any(d in s.path.parents for d in dirs)]
    locations = ({(fn.path, fn.line) for fn in ws.test_fns()
                  if selected_ids.intersection(fn.ids)}
                 if name_filter else None)
    checks, reference_checks, counts = [], [], {}
    for src in sources:
        file_checks, file_counts = _scan_file(ws, src)
        reference_checks += file_checks
        if locations is not None:
            file_checks, file_counts = _scan_file(ws, src, locations)
        checks += file_checks
        counts.update(file_counts)
    _classify(ws, checks, reference_checks)
    return {"checks": checks, "negative_only": _negative_only(ws, counts, selected_ids)}


def _scan_file(ws: Workspace, src: Source,
               locations: set[tuple[Path, int]] | None = None) -> tuple[list[Check], dict]:
    test_lines = ws.test_lines(src.path)
    spans = _fn_spans(src)
    checks, counts = [], defaultdict(Counts)
    for m in ASSERT.finditer(src.masked):
        if src.line_of(m.start()) not in test_lines:
            continue
        fn = _innermost(spans, m.start())
        if locations is not None and (fn is None or (src.path, fn[0]) not in locations):
            continue
        negative, literals = _assertion(src, m, fn)
        if fn is not None:
            tally = counts[(src.path, fn[0])]
            if negative:
                tally.negative += 1
            else:
                tally.positive += 1
        name = fn[3] if fn else ""
        checks += [Check(src.path, src.line_of(q), name, value) for q, value in literals]
    return checks, counts


def _fn_spans(src: Source) -> list[tuple[int, int, int, str]]:
    spans = []
    for m in FN_NAME.finditer(src.masked):
        brace, semi = src.masked.find("{", m.end()), src.masked.find(";", m.end())
        if brace < 0 or 0 <= semi < brace:
            continue
        spans.append((src.line_of(m.start()), brace, matching(src.masked, brace), m.group(1)))
    return spans


def _innermost(spans, offset: int):
    inside = [s for s in spans if s[1] < offset < s[2]]
    return min(inside, key=lambda s: s[2] - s[1]) if inside else None


def _assertion(src: Source, m: re.Match, fn) -> tuple[bool, list[tuple[int, str]]]:
    close = matching(src.masked, m.end() - 1)
    args = split_top_level(src.masked, m.end(), close, (",",))
    if m.group(1) == "assert_ne":
        return True, []
    if m.group(1) == "assert_eq":
        return any(src.masked[a:b].strip() == "None" for a, b in args[:2]), []
    operands = split_top_level(src.masked, *args[0], ("&&", "||"))
    negated = [(a, b) for a, b in operands if _is_negative(src.masked[a:b].strip())]
    literals = [lit for a, b in negated if src.masked[a:b].lstrip().startswith("!")
                for lit in _text_literals(src, a, b, fn)]
    return len(negated) == len(operands), literals


def _is_negative(operand: str) -> bool:
    if operand.startswith("!"):
        return not NEGATIVE_TAIL.search(operand[1:])
    return bool(NEGATIVE_TAIL.search(operand))


def _text_literals(src: Source, start: int, end: int, fn) -> list[tuple[int, str]]:
    found = []
    for call in TEXT_CALL.finditer(src.masked, start, end):
        if call.group(1):
            literal = src.literals.get(call.start(1))
            found += [(literal.quote, literal.value)] if literal else []
        elif fn is not None:
            found += _loop_literals(src, fn, call.group(2))
    return found


def _loop_literals(src: Source, fn, name: str) -> list[tuple[int, str]]:
    for m in FOR_LITERALS.finditer(src.masked, fn[1], fn[2]):
        if m.group(1) == name:
            close = matching(src.masked, m.end() - 1)
            return [(q, l.value) for q, l in src.literals.items() if m.end() <= q < close]
    return []


def _negative_only(ws: Workspace, counts: dict,
                   selected_ids: set[str]) -> list[dict]:
    tests = {(fn.path, fn.line): fn for fn in ws.test_fns()}
    out = []
    for (path, line), tally in sorted(counts.items()):
        fn = tests.get((path, line))
        ids = [i for i in fn.ids if i in selected_ids] if fn else []
        if ids and tally.negative and not tally.positive:
            out.append({"path": ws.rel(path), "line": line, "name": fn.name, "ids": ids,
                        "negative_assertions": tally.negative})
    return out


def _classify(ws: Workspace, checks: list[Check],
              reference_checks: list[Check]) -> None:
    production = _production_corpus(ws)
    inputs: dict[Path, str] = {}
    for check in checks:
        if check.path not in inputs:
            inputs[check.path] = _input_corpus(ws, check.path, reference_checks)
        check.kind = _kind(check.literal, inputs[check.path], production)


def _kind(literal: str, inputs: str, production: tuple[str, str]) -> str:
    if literal in inputs:
        return "input"
    if literal in production[0] or _normalise(literal) in production[1]:
        return "production"
    return "absent"


def _input_corpus(ws: Workspace, path: Path, checks: list[Check]) -> str:
    src, test_lines = ws.sources[path], ws.test_lines(path)
    checked = {(c.line, c.literal) for c in checks if c.path == path}
    values = [l.value for q, l in src.literals.items()
              if src.line_of(q) in test_lines and (src.line_of(q), l.value) not in checked]
    return "\0".join(values + _fixtures(ws, path))


def _fixtures(ws: Workspace, path: Path) -> list[str]:
    package = next((d for d in ws.packages.values() if d in path.parents), None)
    files = _tracked(ws, package) if package else []
    return [f.read_text(errors="replace") for f in files if FIXTURE_DIRS & set(f.parts)]


def _production_corpus(ws: Workspace) -> tuple[str, str]:
    """Text the program could emit: non-test Rust and the files it embeds."""
    texts = []
    for path, src in ws.sources.items():
        if path in ws.test_files:
            continue
        test_lines = ws.test_lines(path)
        texts.append("\n".join(l for n, l in enumerate(src.text.splitlines(), 1) if n not in test_lines))
        texts += [_read(f) for f in _embedded(src, test_lines)]
    joined = "\0".join(texts)
    return joined, _normalise(joined)


def _embedded(src: Source, test_lines: set[int]) -> list[Path]:
    files = []
    for m in INCLUDE.finditer(src.masked):
        literal = src.literals.get(m.end() - 1)
        if literal and src.line_of(m.start()) not in test_lines:
            files.append(src.path.parent / literal.value)
    return files


def _read(path: Path) -> str:
    try:
        return path.read_text()
    except (UnicodeDecodeError, OSError):
        return ""


def _tracked(ws: Workspace, folder: Path) -> list[Path]:
    out = subprocess.run(["git", "ls-files", "-z", "--", str(folder)], cwd=ws.root,
                         capture_output=True, text=True, check=True).stdout
    return [p for p in (ws.root / f for f in out.split("\0") if f) if p.is_file()]


def _normalise(text: str) -> str:
    """Joins text a doc comment or string continuation wraps across lines."""
    text = re.sub(r"\s*\n\s*(?://[/!]?\s?)?", " ", text)
    return re.sub(r"[ \t]+", " ", text)
