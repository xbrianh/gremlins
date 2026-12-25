#!/usr/bin/env python3
"""Check every findings file in a run directory and render report.md and findings.json.

Each findings/<name>.json holds a JSON list of findings. A finding that breaks the schema
stops the run with its file and index, so a reviewer's output is fixed, not dropped.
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


def main() -> None:
    if len(sys.argv) != 2:
        sys.exit("usage: report.py <run directory>")
    run = Path(sys.argv[1])
    findings = [f for path in sorted((run / "findings").glob("*.json")) for f in _load(path)]
    findings.sort(key=lambda f: (list(CATEGORIES).index(f["category"]),
                                 SEVERITIES.index(f["severity"]), VERDICTS.index(f["verdict"]),
                                 f["path"], f["line"]))
    for index, finding in enumerate(findings, 1):
        finding["id"] = f"P{index:03d}"
    (run / "findings.json").write_text(json.dumps(findings, indent=1))
    (run / "report.md").write_text(_render(run, findings))
    print(run / "report.md")


def _load(path: Path) -> list[dict]:
    try:
        items = json.loads(path.read_text())
    except json.JSONDecodeError as e:
        sys.exit(f"{path}: not JSON: {e}")
    if not isinstance(items, list):
        sys.exit(f"{path}: expected a JSON list")
    for index, item in enumerate(items):
        problem = _problem(item)
        if problem:
            sys.exit(f"{path}[{index}]: {problem}")
        item["source"] = path.stem
    return items


def _problem(item) -> str | None:
    if not isinstance(item, dict):
        return "not an object"
    for key, kind in REQUIRED.items():
        if not isinstance(item.get(key), kind):
            return f"{key} must be a {kind.__name__}"
    for key, kind in OPTIONAL.items():
        if key in item and not isinstance(item[key], kind):
            return f"{key} must be a {kind.__name__}"
    unknown = set(item) - set(REQUIRED) - set(OPTIONAL)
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
    out.append("")
    for key, title in CATEGORIES.items():
        group = [f for f in findings if f["category"] == key]
        out += [f"## {title} ({len(group)})", ""]
        if not group:
            out += ["None.", ""]
        for f in group:
            out += _block(f)
    return "\n".join(out)


def _block(f: dict) -> list[str]:
    lines = [f"### {f['id']} · {f['severity']} · {f['verdict']}: {f['title']}", "",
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
