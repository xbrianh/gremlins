"""Tests that exercise derive-generated code, which llvm-cov cannot see.

rustc instruments only code written in the source, so behaviour that lives in a derive and its
attributes (serde renames and defaults, clap arguments and help, thiserror messages) leaves no
coverage. Two such tests can state different promises and still look identical.
"""

from __future__ import annotations

import re

from workspace import Workspace

PATTERNS = {
    "serde": re.compile(r"\b(?:serde_json|serde_yaml|toml)::(?:from_|to_)|\b(?:from_value|to_value)\("),
    "clap": re.compile(r"\b(?:try_)?parse_from\(|::command\(\)|\brender_(?:long_)?help\("),
    "error text": re.compile(r"\b(?:unwrap_err|expect_err\([^)]*)\(?\)\.to_string\(\)|\berr\w*\.to_string\(\)"),
}


def flags(ws: Workspace) -> dict[str, list[str]]:
    found = {}
    for fn in ws.test_fns():
        body = ws.sources[fn.path].text[fn.body[0]:fn.body[1]]
        kinds = [kind for kind, pattern in PATTERNS.items() if pattern.search(body)]
        if kinds:
            found.update({test_id: kinds for test_id in fn.ids})
    return found
