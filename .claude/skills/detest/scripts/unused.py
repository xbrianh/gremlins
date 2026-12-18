"""Production definitions with no name reference outside test code."""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from rustsrc import Source, matching
from workspace import Workspace

IDENT = re.compile(r"(?:r#)?\b[A-Za-z_]\w*\b")
ITEM = re.compile(
    r"\b(fn|struct|enum|trait|type|const(?=\s+(?:r#)?[A-Za-z_]\w*\s*:(?!:))|static)"
    r"\s+(?:mut\s+)?((?:r#)?[A-Za-z_]\w*)"
)
IMPL = re.compile(r"\bimpl\b")
HEADER_TOKEN = re.compile(r"->|(?:r#)?[A-Za-z_]\w*|[^\s]")
DERIVE = re.compile(r"#\[\s*derive\s*\(")
FORMAT_CAPTURE = re.compile(
    r"\{\{|\}\}|\{(?P<field>[A-Za-z_]\w*|[0-9]*)(?::(?P<spec>[^{}]*))?\}"
)
FORMAT_PARAMETER = re.compile(r"\b([A-Za-z_]\w*)\$")
SERDE = re.compile(r"#\s*\[\s*serde\s*\(")
SERDE_PATH = re.compile(
    r'\b(?P<key>default|deserialize_with|serialize_with|with|skip_serializing_if|getter|'
    r'from|try_from|into)\s*=\s*(?P<quote>")'
)


@dataclass(frozen=True)
class Item:
    name: str
    kind: str
    path: Path
    line: int


def scan(ws: Workspace, packages: list[str]) -> dict:
    owners = sorted(ws.packages.items(), key=lambda p: len(p[1].parts), reverse=True)
    production, tests = _references(ws)
    groups = {"no_references": [], "test_only": []}
    for path, src in sorted(ws.sources.items()):
        owner = next((name for name, root in owners if path.is_relative_to(root)), None)
        if owner is None or (packages and owner not in packages):
            continue
        for item in _items(ws, src):
            own = (path, item.line)
            if production[item.name] - {own}:
                continue
            refs = [r for r in tests[item.name] if (r[0], r[1]) != own]
            finding = {"name": item.name, "kind": item.kind, "path": ws.rel(path),
                       "line": item.line, "tests": sorted({t for _, _, ids in refs for t in ids})}
            groups["test_only" if refs else "no_references"].append(finding)
    return groups


def _items(ws: Workspace, src: Source):
    trait_impls = list(_trait_impls(src.masked))
    derived = [_definition_header(src, m.start()) for m in DERIVE.finditer(src.masked)]
    for m in ITEM.finditer(src.masked):
        kind, name = m.group(1), m.group(2).removeprefix("r#")
        if kind == "const" and not _constant_item(src.masked, m.start()):
            continue
        line = src.line_of(m.start(2))
        if name in {"main", "fn", "unsafe", "extern"} or ws.is_test_code(src.path, line):
            continue
        if any(start <= m.start() < end for start, end in derived):
            continue
        if kind == "fn" and any(start <= m.start() < end for start, end in trait_impls):
            continue
        yield Item(name, kind, src.path, line)


def _trait_impls(masked: str):
    """Walk headers without mistaking const blocks or higher-ranked bounds for impls."""
    for impl in IMPL.finditer(masked):
        stack = []
        trait, where = False, False
        pos = impl.end()
        while token := HEADER_TOKEN.search(masked, pos):
            word = token.group()
            pos = token.end()
            if not stack:
                if word == ";":
                    break
                if word == "{":
                    if trait:
                        yield pos, matching(masked, token.start())
                    break
                if word == "where":
                    where = True
                elif word == "for" and not where:
                    # `for<'a>` binds lifetimes; only `Trait for Type` separates types.
                    following = HEADER_TOKEN.search(masked, pos)
                    if following and following.group() != "<":
                        trait = True
            if word == "{":
                pos = matching(masked, token.start()) + 1
            elif word in ("<", "[", "("):
                stack.append({"<": ">", "[": "]", "(": ")"}[word])
            elif stack and word == stack[-1]:
                stack.pop()


def _constant_item(masked: str, start: int) -> bool:
    """A constant follows an item boundary, optionally attributes and visibility."""
    prefix = masked[:start].rstrip()
    visibility = re.search(r"\bpub(?:\s*\([^()]*\))?$", prefix)
    if visibility:
        prefix = prefix[:visibility.start()].rstrip()
    while prefix.endswith("]"):
        depth, pos = 1, len(prefix) - 2
        while pos >= 0 and depth:
            if prefix[pos] == "]":
                depth += 1
            elif prefix[pos] == "[":
                depth -= 1
            pos -= 1
        if depth or pos < 0 or prefix[pos] != "#":
            return False
        prefix = prefix[:pos].rstrip()
    return not prefix or prefix[-1] in ";{}"


def _definition_header(src: Source, start: int) -> tuple[int, int]:
    pos = start
    while src.masked.startswith("#[", pos):
        pos = matching(src.masked, pos + 1) + 1
        while pos < len(src.masked) and src.masked[pos].isspace():
            pos += 1
    end = re.search(r"[;{]", src.masked[pos:])
    return start, pos + end.start() if end else len(src.masked)


def _literal_references(src: Source):
    """Treat format captures and serde paths as names, not arbitrary string words."""
    for literal in src.literals.values():
        for name in _format_names(literal.value):
            yield literal.quote, name
    for attr in SERDE.finditer(src.masked):
        end = matching(src.masked, attr.end() - 1)
        for value in SERDE_PATH.finditer(src.masked, attr.end(), end):
            literal = src.literals[value.start("quote")]
            name = _serde_name(value.group("key"), literal.value)
            if name:
                yield literal.quote, name


def _format_names(value: str):
    for capture in FORMAT_CAPTURE.finditer(value):
        field = capture.group("field")
        if field and IDENT.fullmatch(field):
            yield field
        yield from FORMAT_PARAMETER.findall(capture.group("spec") or "")


def _serde_name(key: str, value: str) -> str | None:
    if key in {"from", "try_from", "into"}:
        depth, outer = 0, []
        for char in value:
            if char == "<":
                depth += 1
                outer.append(" ")
            elif char == ">":
                depth -= 1
            elif depth == 0:
                outer.append(char)
        value = "".join(outer)
    names = IDENT.findall(value)
    return names[-1].removeprefix("r#") if names else None


def _names(src: Source):
    names = ((m.start(), m.group().removeprefix("r#")) for m in IDENT.finditer(src.masked))
    return sorted((*names, *_literal_references(src)))


def _references(ws: Workspace):
    production, tests = defaultdict(set), defaultdict(list)
    functions = defaultdict(list)
    for fn in ws.test_fns():
        functions[fn.path].append(fn)
    for path, src in ws.sources.items():
        if not any(path.is_relative_to(root) for root in ws.packages.values()):
            continue
        ranges = sorted(
            [(fn.body[0], fn.body[1], tuple(fn.ids or [f"{ws.rel(path)}:{fn.line}::{fn.name}"]))
             for fn in functions[path]],
            key=lambda r: r[0],
        )
        cursor, active = 0, []
        for offset, name in _names(src):
            while cursor < len(ranges) and ranges[cursor][0] <= offset:
                active.append(ranges[cursor])
                cursor += 1
            active = [r for r in active if r[1] >= offset]
            line = src.line_of(offset)
            if not ws.is_test_code(path, line):
                production[name].add((path, line))
                continue
            ids = tuple(i for _, _, ids in active for i in ids)
            tests[name].append((path, line, ids))
    return production, tests
