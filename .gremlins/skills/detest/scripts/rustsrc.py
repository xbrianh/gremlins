"""Just enough Rust lexing to find string literals, brackets and items."""

from __future__ import annotations

import bisect
import re
from dataclasses import dataclass
from pathlib import Path

CANDIDATE = re.compile(r"""/[/*]|["']|(?<![A-Za-z0-9_])(?:[bc]?r#*"|[bc]")""")
RAW_START = re.compile(r'[bc]?r(#*)"')
PREFIXED_QUOTE = re.compile(r'[bc]"')
BRACKET = re.compile(r"[\[\](){}]")
ESCAPE = re.compile(r"\\(u\{[0-9a-fA-F_]+\}|x[0-9a-fA-F]{2}|\n\s*|.)", re.S)
SIMPLE_ESCAPES = {"n": "\n", "t": "\t", "r": "\r", "0": "\0"}


@dataclass(frozen=True)
class Literal:
    quote: int
    value: str


class Source:
    """A Rust file plus a same-length copy with comments and literal contents blanked."""

    def __init__(self, path: Path, text: str):
        self.path = path
        self.text = text
        self.masked, self.literals = mask(text)
        self._line_starts = [0] + [m.end() for m in re.finditer("\n", text)]

    def line_of(self, offset: int) -> int:
        return bisect.bisect_right(self._line_starts, offset)

    def line_start(self, line: int) -> int:
        return self._line_starts[line - 1] if line <= len(self._line_starts) else len(self.text)

    def lines_between(self, start: int, end: int) -> range:
        return range(self.line_of(start), self.line_of(end) + 1)

    def line_count(self) -> int:
        return len(self._line_starts)


def mask(text: str) -> tuple[str, dict[int, Literal]]:
    out, literals, i = list(text), {}, 0
    while m := CANDIDATE.search(text, i):
        token = _token_at(text, m.start())
        if token is None:
            i = m.start() + 1
            continue
        end, quote, value = token
        _blank(out, m.start(), end)
        if quote is not None:
            out[quote] = out[end - 1] = '"'
            literals[quote] = Literal(quote, value)
        i = end
    return "".join(out), literals


def _blank(out: list[str], start: int, end: int) -> None:
    for j in range(start, end):
        if out[j] != "\n":
            out[j] = " "


def _token_at(text: str, i: int):
    if text.startswith("//", i):
        end = text.find("\n", i)
        return (len(text) if end < 0 else end), None, None
    if text.startswith("/*", i):
        return _block_comment_end(text, i), None, None
    if m := RAW_START.match(text, i):
        return _raw_string(text, m)
    if PREFIXED_QUOTE.match(text, i):
        return _string(text, i + 1)
    if text[i] == '"':
        return _string(text, i)
    if text[i] == "'":
        end = _char_end(text, i)
        return (end, None, None) if end else None
    return None


def _raw_string(text: str, m: re.Match):
    quote, close = m.end() - 1, '"' + m.group(1)
    end = text.find(close, quote + 1)
    end = len(text) if end < 0 else end + len(close)
    return end, quote, text[quote + 1 : end - len(close)]


def _string(text: str, quote: int):
    j = quote + 1
    while j < len(text) and text[j] != '"':
        j += 2 if text[j] == "\\" else 1
    return min(j + 1, len(text)), quote, unescape(text[quote + 1 : j])


def _char_end(text: str, i: int) -> int | None:
    if text.startswith("\\", i + 1):
        end = text.find("'", i + 3)
        return end + 1 if end > 0 else None
    if i + 2 < len(text) and text[i + 2] == "'":
        return i + 3
    return None


def _block_comment_end(text: str, i: int) -> int:
    depth, j = 0, i
    while j < len(text):
        if text.startswith("/*", j):
            depth, j = depth + 1, j + 2
        elif text.startswith("*/", j):
            depth, j = depth - 1, j + 2
            if depth == 0:
                return j
        else:
            j += 1
    return len(text)


def unescape(raw: str) -> str:
    return ESCAPE.sub(_unescape_one, raw)


def _unescape_one(m: re.Match) -> str:
    e = m.group(1)
    if e.startswith("u{"):
        return chr(int(e[2:-1].replace("_", ""), 16))
    if e.startswith("x"):
        return chr(int(e[1:], 16))
    if e.startswith("\n"):
        return ""
    return SIMPLE_ESCAPES.get(e, e)


def matching(masked: str, opener: int) -> int:
    depth = 0
    for m in BRACKET.finditer(masked, opener):
        depth += 1 if m.group() in "([{" else -1
        if depth == 0:
            return m.start()
    return len(masked) - 1


def item_end(masked: str, start: int) -> int:
    """End offset of the item starting at `start`: its `;`, or the brace closing its body."""
    m = re.compile(r"[;{]").search(masked, start)
    if m is None:
        return len(masked)
    return m.start() if m.group() == ";" else matching(masked, m.start())


def split_top_level(masked: str, start: int, end: int, separators: tuple[str, ...]) -> list[tuple[int, int]]:
    parts, depth, begin, j = [], 0, start, start
    while j < end:
        ch = masked[j]
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        elif depth == 0 and (sep := next((s for s in separators if masked.startswith(s, j)), None)):
            parts.append((begin, j))
            begin = j = j + len(sep)
            continue
        j += 1
    parts.append((begin, end))
    return parts
