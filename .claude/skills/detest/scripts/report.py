"""Writes the findings as report.json (everything) and report.md (for reading top-down)."""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import asdict
from pathlib import Path

from workspace import Workspace


def write(ws: Workspace, out: Path, scope: str, negatives: dict, coverage: dict | None,
          overlap: dict | None) -> Path:
    where = {i: f"{ws.rel(fn.path)}:{fn.line}" for fn in ws.test_fns() for i in fn.ids}
    negative_only = {i for n in negatives["negative_only"] for i in n["ids"]}
    data = {
        "scope": scope,
        "failed_alone": sorted(t for t, r in (coverage or {}).items() if r["status"] != "pass"),
        "negative_checks": [dict(asdict(c), path=ws.rel(c.path)) for c in negatives["checks"]],
        "negative_only": negatives["negative_only"],
        "overlap": _overlap_json(overlap),
    }
    (out / "report.json").write_text(json.dumps(data, indent=2))
    md = _markdown(data, overlap, where, negative_only)
    (out / "report.md").write_text(md)
    return out / "report.md"


def _overlap_json(overlap: dict | None) -> dict | None:
    if overlap is None:
        return None
    return dict(overlap, partial=[asdict(n) for n in overlap["partial"]])


def _markdown(data: dict, overlap: dict | None, where: dict, negative_only: set[str]) -> str:
    out = [f"# detest report: {data['scope']}", ""]
    out += _failed(data["failed_alone"])
    out += _checks(data["negative_checks"])
    out += _negative_only(data["negative_only"])
    if overlap is None:
        out += ["Coverage was not collected (--negatives-only).", ""]
        return "\n".join(out)
    out += _no_lines(overlap["no_production_lines"], where)
    out += _clusters(overlap["clusters"], where, negative_only)
    out += _partial(overlap["partial"], where, negative_only)
    return "\n".join(out)


def _failed(tests: list[str]) -> list[str]:
    if not tests:
        return []
    return ["## Did not pass when run alone (excluded from overlap)", "", *[f"- `{t}`" for t in tests], ""]


def _checks(checks: list[dict]) -> list[str]:
    out = ["## Checks that text is absent", ""]
    for kind in ("absent", "production", "input"):
        group = [c for c in checks if c["kind"] == kind]
        out += [f"### {kind} ({len(group)})", ""]
        out += [f"- `{c['path']}:{c['line']}` `{c['function']}` {json.dumps(c['literal'])}" for c in group]
        out.append("")
    return out


def _negative_only(tests: list[dict]) -> list[str]:
    out = [f"## Tests whose every assertion is negative ({len(tests)})", ""]
    out += [f"- `{t['path']}:{t['line']}` `{t['name']}` ({t['negative_assertions']})" for t in tests]
    return out + [""]


def _no_lines(tests: list[str], where: dict) -> list[str]:
    out = [f"## Tests that reach no production line ({len(tests)})", ""]
    return out + [f"- {_test(t, where)}" for t in tests] + [""]


def _clusters(clusters: list[dict], where: dict, negative_only: set[str]) -> list[str]:
    out = [f"## Clusters: identical or subset coverage ({len(clusters)})", ""]
    for n, cluster in enumerate(clusters, 1):
        relations = cluster["relations"]
        out.append(f"### Cluster {n} ({len(cluster['tests'])} tests)")
        out.append("")
        for t in cluster["tests"]:
            rel = relations.get(t)
            note = f" — {rel['relation']} of `{_short(rel['of'])}`" if rel else " — root"
            out.append(f"- {_test(t, where, negative_only)}{note}")
        out.append("")
    return out


def _partial(neighbours: list, where: dict, negative_only: set[str]) -> list[str]:
    out = ["## Partial overlap, by weighted share of the test its neighbour also reaches", ""]
    for n in neighbours:
        files = Counter(l.rsplit(":", 1)[0] for l in n.own_lines)
        own = ", ".join(f"{f} ({c})" for f, c in files.most_common())
        out.append(f"- {n.containment:.3f} {_test(n.test, where, negative_only)}"
                   f" vs `{_short(n.neighbour)}`; own lines: {own}")
    return out + [""]


def _test(test: str, where: dict, negative_only: set[str] = frozenset()) -> str:
    flag = " **negative-only**" if test in negative_only else ""
    return f"`{_short(test)}` ({where.get(test, '?')}){flag}"


def _short(test: str) -> str:
    return test.split("::", 1)[1] if "::" in test else test
