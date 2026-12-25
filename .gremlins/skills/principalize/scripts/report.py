#!/usr/bin/env python3
"""Check reviewers' findings, and render the merged findings of a run as report.md and findings.json.

    report.py check <file>    check one reviewer's findings file (reviews/<unit>.<model>.json)
    report.py render <run>    check findings/*.json, which also say who found each, and render

A finding that breaks the schema stops with its file and index, so it is fixed, not dropped.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

CATEGORIES = {
    "bug": "Incorrect code and bugs",
    "principle": "Design principles not upheld",
    "letter-not-spirit": "Letter, not spirit",
    "unneeded-test": "Tests that are not needed",
    "double-cover": "Double coverage",
}
SEVERITIES = ["high", "medium", "low"]
VERDICTS = ["confirmed", "plausible"]
REQUIRED = {"category": str, "severity": str, "verdict": str, "path": str, "line": int,
            "title": str, "issue": str, "evidence": list, "fix": str}
OPTIONAL = {"rule": str, "tests": list}
FINDERS = ["opus", "sonnet", "cross"]


def main() -> None:
    if len(sys.argv) != 3 or sys.argv[1] not in {"check", "render"}:
        sys.exit("usage: report.py check <findings file> | report.py render <run directory>")
    if sys.argv[1] == "check":
        print(f"{len(_load(Path(sys.argv[2]), merged=False))} findings")
        return
    run = Path(sys.argv[2])
    findings = [f for path in sorted((run / "findings").glob("*.json")) for f in _load(path, merged=True)]
    findings.sort(key=lambda f: (list(CATEGORIES).index(f["category"]),
                                 SEVERITIES.index(f["severity"]), VERDICTS.index(f["verdict"]),
                                 f["path"], f["line"]))
    for index, finding in enumerate(findings, 1):
        finding["id"] = f"P{index:03d}"
    (run / "findings.json").write_text(json.dumps(findings, indent=1))
    (run / "report.md").write_text(_render(run, findings))
    print(run / "report.md")


def _load(path: Path, merged: bool) -> list[dict]:
    try:
        items = json.loads(path.read_text())
    except json.JSONDecodeError as e:
        sys.exit(f"{path}: not JSON: {e}")
    if not isinstance(items, list):
        sys.exit(f"{path}: expected a JSON list")
    for index, item in enumerate(items):
        problem = _problem(item, merged)
        if problem:
            sys.exit(f"{path}[{index}]: {problem}")
    return items


def _problem(item, merged: bool) -> str | None:
    if not isinstance(item, dict):
        return "not an object"
    required = dict(REQUIRED, found_by=list) if merged else REQUIRED
    for key, kind in required.items():
        if not isinstance(item.get(key), kind):
            return f"{key} must be a {kind.__name__}"
    for key, kind in OPTIONAL.items():
        if key in item and not isinstance(item[key], kind):
            return f"{key} must be a {kind.__name__}"
    unknown = set(item) - set(required) - set(OPTIONAL)
    if unknown:
        return f"unknown keys {sorted(unknown)}"
    if item["category"] not in CATEGORIES:
        return f"category must be one of {list(CATEGORIES)}"
    if item["severity"] not in SEVERITIES:
        return f"severity must be one of {SEVERITIES}"
    if item["verdict"] not in VERDICTS:
        return f"verdict must be one of {VERDICTS}"
    if item["category"] in {"principle", "letter-not-spirit"} and not item.get("rule"):
        return "principle and letter-not-spirit findings name the rule they break"
    if item["category"] == "double-cover" and len(item.get("tests", [])) < 2:
        return "double-cover findings name at least two tests"
    if not item["evidence"]:
        return "evidence must cite at least one path:line"
    if merged and (not item["found_by"] or set(item["found_by"]) - set(FINDERS)):
        return f"found_by must list who found it, from {FINDERS}"
    return None


def _render(run: Path, findings: list[dict]) -> str:
    meta = json.loads((run / "meta.json").read_text()) if (run / "meta.json").exists() else {}
    out = [f"# principalize report: {meta.get('scope', run.name)}", ""]
    if meta:
        out += [f"Reviewed `{meta.get('ref', '?')}` in {meta.get('units', '?')} units.", ""]
    out += ["| Category | High | Medium | Low |", "|---|---|---|---|"]
    for key, title in CATEGORIES.items():
        counts = [sum(1 for f in findings if f["category"] == key and f["severity"] == s) for s in SEVERITIES]
        out.append(f"| {title} | " + " | ".join(map(str, counts)) + " |")
    out += ["", "| Category | Both models | Opus only | Sonnet only | Cross-unit pass |", "|---|---|---|---|---|"]
    for key, title in CATEGORIES.items():
        group = [set(f["found_by"]) for f in findings if f["category"] == key]
        counts = [sum(1 for g in group if {"opus", "sonnet"} <= g),
                  sum(1 for g in group if "opus" in g and "sonnet" not in g),
                  sum(1 for g in group if "sonnet" in g and "opus" not in g),
                  sum(1 for g in group if "cross" in g)]
        out.append(f"| {title} | " + " | ".join(map(str, counts)) + " |")
    out += ["", "A finding the cross-unit pass shares with a model counts in both columns.", ""]
    for key, title in CATEGORIES.items():
        group = [f for f in findings if f["category"] == key]
        out += [f"## {title} ({len(group)})", ""]
        if not group:
            out += ["None.", ""]
        for f in group:
            out += _block(f)
    return "\n".join(out)


def _finders(f: dict) -> str:
    names = {"opus": "Opus", "sonnet": "Sonnet", "cross": "cross-unit pass"}
    return " + ".join(names[k] for k in FINDERS if k in f["found_by"])


def _block(f: dict) -> list[str]:
    lines = [f"### {f['id']} · {f['severity']} · {f['verdict']} · {_finders(f)}: {f['title']}", "",
             f"`{f['path']}:{f['line']}`", ""]
    if f.get("rule"):
        lines.append(f"- **Rule:** {f['rule']}")
    if f.get("tests"):
        lines.append("- **Tests:** " + ", ".join(f"`{t}`" for t in f["tests"]))
    lines += [f"- **Issue:** {f['issue']}",
              "- **Evidence:** " + ", ".join(f"`{e}`" for e in f["evidence"]),
              f"- **Fix:** {f['fix']}", ""]
    return lines


if __name__ == "__main__":
    main()
