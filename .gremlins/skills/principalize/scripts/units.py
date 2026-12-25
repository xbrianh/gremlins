#!/usr/bin/env python3
"""Split the code under review into units one reviewer can read whole.

A module is a Rust file together with its tests (`x_tests.rs`, `x/tests.rs`, `x/tests/`) and
the AGENTS.md beside it. Scope is every module of the given paths, or by default every module
with a file the current branch changed against the merge base with main; only names are
compared, never contents. Modules are packed in path order into units under the byte budget;
a module over the budget is split by file. Writes units.json into the output directory and
prints one line per unit.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

SOURCE_SUFFIXES = {".rs", ".md", ".py", ".sh", ".toml"}


def main() -> None:
    args = _args()
    root = Path(_git("rev-parse", "--show-toplevel"))
    files = [f for f in _git("ls-files", "-co", "--exclude-standard").splitlines()
             if Path(f).suffix in SOURCE_SUFFIXES and (root / f).is_file()]
    wanted = _scope(files, args.paths, args.base)
    modules: dict[str, list[str]] = {}
    for f in files:
        if module(f) in wanted:
            modules.setdefault(module(f), []).append(f)
    units = pack(modules, lambda f: (root / f).stat().st_size, args.budget)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "units.json").write_text(json.dumps(units, indent=1))
    for u in units:
        print(f"{u['id']}  {u['bytes'] // 1024:>4} KB  {len(u['files']):>3} files  {u['modules'][0]}"
              + (f" … {u['modules'][-1]}" if len(u["modules"]) > 1 else ""))
    print(f"{len(units)} units, {sum(u['bytes'] for u in units) // 1024} KB -> {out / 'units.json'}")


def _args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("paths", nargs="*", help="files or directories to review (default: modules the branch touched)")
    ap.add_argument("--base", default="main", help="branch whose merge base sets the default scope")
    ap.add_argument("--budget", type=int, default=150_000, help="bytes of source per unit")
    ap.add_argument("--out", required=True, help="directory for units.json")
    return ap.parse_args()


def _git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout.strip()


def _scope(files: list[str], paths: list[str], base: str) -> set[str]:
    if paths:
        prefixes = [p.rstrip("/") for p in paths]
        chosen = [f for f in files if any(f == p or f.startswith(p + "/") for p in prefixes)]
    else:
        merge_base = _git("merge-base", base, "HEAD")
        changed = set(_git("diff", "--name-only", merge_base).splitlines())
        changed |= set(_git("ls-files", "-o", "--exclude-standard").splitlines())
        chosen = [f for f in files if f in changed]
    if not chosen:
        sys.exit("nothing in scope")
    return {module(f) for f in chosen}


def module(path: str) -> str:
    """The module a file belongs to: tests and AGENTS.md join the module they sit beside."""
    p = Path(path)
    if p.name == "AGENTS.md" or p.name == "mod.rs":
        return str(p.parent)
    parts = list(p.with_suffix("").parts)
    if "tests" in parts[:-1]:
        parts = parts[:parts.index("tests")]
    elif parts[-1] == "tests":
        parts = parts[:-1]
    else:
        parts[-1] = parts[-1].removesuffix("_tests").removesuffix("_test")
    return "/".join(parts) or "."


def pack(modules: dict[str, list[str]], size, budget: int) -> list[dict]:
    units, current = [], {"modules": [], "files": [], "bytes": 0}

    def close():
        nonlocal current
        if current["files"]:
            units.append(current)
        current = {"modules": [], "files": [], "bytes": 0}

    for name in sorted(modules):
        files = sorted(modules[name])
        total = sum(size(f) for f in files)
        if total > budget:
            close()
            for f in files:
                if current["bytes"] + size(f) > budget:
                    close()
                if name not in current["modules"]:
                    current["modules"].append(name)
                current["files"].append(f)
                current["bytes"] += size(f)
            close()
            continue
        if current["bytes"] + total > budget:
            close()
        current["modules"].append(name)
        current["files"] += files
        current["bytes"] += total
    close()
    for index, unit in enumerate(units, 1):
        unit["id"] = f"u{index:02d}"
    return units


if __name__ == "__main__":
    main()
