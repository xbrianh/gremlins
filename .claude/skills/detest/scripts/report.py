"""Writes the findings as report.json (everything) and report.md (for reading top-down)."""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import asdict
from pathlib import Path

from workspace import Workspace


def write(ws: Workspace, out: Path, scope: str, negatives: dict, derived: dict[str, list[str]],
          coverage: dict | None, overlap: dict | None, test_only_code: dict) -> Path:
    label = _labeller(ws, negatives, derived)
    data = {
        "scope": scope,
        "failed_alone": sorted(t for t, r in (coverage or {}).items() if r["status"] != "pass"),
        "unmeasured_coverage": sorted(t for t, r in (coverage or {}).items()
                                      if r["status"] == "pass" and r["lines"] is None),
        "negative_checks": [dict(asdict(c), path=ws.rel(c.path)) for c in negatives["checks"]],
        "negative_only": negatives["negative_only"],
        "derived": derived,
        "overlap": _overlap_json(overlap),
        "test_only_code": test_only_code,
        "test_only_code_scope": "package-wide static scan; not restricted by the test-name filter",
    }
    (out / "report.json").write_text(json.dumps(data, indent=2))
    md = _markdown(data, overlap, label)
    (out / "report.md").write_text(md)
    return out / "report.md"


def _overlap_json(overlap: dict | None) -> dict | None:
    if overlap is None:
        return None
    return dict(overlap, **{key: [asdict(n) for n in overlap[key]]
                            for key in ("partial", "contained_elsewhere")})


def _labeller(ws: Workspace, negatives: dict, derived: dict[str, list[str]]):
    where = {i: f"{ws.rel(fn.path)}:{fn.line}" for fn in ws.test_fns() for i in fn.ids}
    negative_only = {i for n in negatives["negative_only"] for i in n["ids"]}

    def label(test: str) -> str:
        flags = [" **negative-only**"] if test in negative_only else []
        flags += [f" **derived: {', '.join(derived[test])}**"] if test in derived else []
        return f"`{_short(test)}` ({where.get(test, '?')}){''.join(flags)}"
    return label


def _markdown(data: dict, overlap: dict | None, label) -> str:
    out = [f"# detest report: {data['scope']}", ""]
    out += _failed(data["failed_alone"])
    out += _unmeasured(data["unmeasured_coverage"])
    out += _checks(data["negative_checks"])
    out += _negative_only(data["negative_only"])
    if overlap is None:
        out += ["Coverage was not collected (--negatives-only).", ""]
        out += _test_only_code(data["test_only_code"])
        return "\n".join(out)
    out += _no_lines(overlap["no_production_lines"], label)
    out += _test_only_code(data["test_only_code"])
    out += _clusters(overlap["clusters"], label)
    out += _contained_elsewhere(overlap["contained_elsewhere"], label)
    out += _cost_ranking(overlap["cost_ranking"], label)
    out += _partial(overlap["partial"], label)
    return "\n".join(out)


def _failed(tests: list[str]) -> list[str]:
    if not tests:
        return []
    return ["## Did not pass when run alone (excluded from overlap)", "", *[f"- `{t}`" for t in tests], ""]


def _unmeasured(tests: list[str]) -> list[str]:
    if not tests:
        return []
    return [f"## Passed but coverage was not measured ({len(tests)})", "",
            "No raw profiles were produced. These tests are excluded from overlap,",
            "no-production-line findings, clusters, and cost ranking; they are not failures.",
            "", *[f"- `{t}`" for t in tests], ""]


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


def _no_lines(tests: list[str], label) -> list[str]:
    out = [f"## Tests that reach no production line ({len(tests)})", ""]
    return out + [f"- {label(t)}" for t in tests] + [""]


def _test_only_code(groups: dict) -> list[str]:
    out = ["## Production code only tests reach", "",
           "Scope: package-wide static scan, not restricted by the test-name filter.", "",
           "Static name matching includes identifiers, inline format captures in all strings,",
           "and serde attribute paths. An item sharing a referenced name is missed; other",
           "macro-only references may still be listed falsely.", ""]
    for key, title in (("no_references", "No references at all"),
                       ("test_only", "Referenced only by tests")):
        items = groups[key]
        out += [f"### {title} ({len(items)})", ""]
        for item in items:
            out.append(f"- `{item['path']}:{item['line']}` {item['kind']} `{item['name']}`")
            out += [f"  - `{test}`" for test in item["tests"]]
        out.append("")
    return out


def _clusters(clusters: list[dict], label) -> list[str]:
    out = [f"## Clusters: identical or subset coverage ({len(clusters)})", ""]
    for n, cluster in enumerate(clusters, 1):
        relations = cluster["relations"]
        out.append(f"### Cluster {n} ({len(cluster['tests'])} tests)")
        out.append("")
        for t in cluster["tests"]:
            rel = relations.get(t)
            note = f" — {rel['relation']} of {label(rel['of'])}" if rel else " — root"
            out.append(f"- {label(t)}{note}")
        out.append("")
    return out


def _partial(neighbours: list, label) -> list[str]:
    out = ["## Partial overlap, by weighted share of the test its neighbour also reaches", ""]
    for n in neighbours:
        files = Counter(l.rsplit(":", 1)[0] for l in n.own_lines)
        own = ", ".join(f"{f} ({c})" for f, c in files.most_common())
        out.append(f"- {n.containment:.3f} {label(n.test)}"
                   f" vs {label(n.neighbour)}; own lines: {own}")
    return out + [""]


def _contained_elsewhere(neighbours: list, label) -> list[str]:
    out = [f"## Contained in a test elsewhere ({len(neighbours)})", ""]
    return out + [f"- {label(n.test)} — {n.relation} of {label(n.neighbour)}"
                  for n in neighbours] + [""]


def _cost_ranking(ranking: list[dict], label) -> list[str]:
    out = [f"## Test cost against contribution ({len(ranking)})", "",
           "Body lines include braces and blank lines. Added share is weighted coverage not",
           "reached by the nearest neighbour; without one, all coverage is added.",
           "Among measured costs, nothing added comes first, largest body first;",
           "then least added share per body line. Missing body lengths are unranked.",
           "This is a reading order, not a cut-off.", ""]
    unranked = False
    for r in ranking:
        if r["body_lines"] is None and not unranked:
            out += ["", "### Unranked — body length unavailable", ""]
            unranked = True
        neighbour = f" vs {label(r['neighbour'])}" if r["neighbour"] else " (no neighbour)"
        body = f"body {r['body_lines']} lines; " if r["body_lines"] is not None else ""
        out.append(f"- {label(r['test'])}: {body}"
                   f"adds {r['added_share']:.3f} weighted share, {r['added_lines']} lines{neighbour}")
    return out + [""]


def _short(test: str) -> str:
    return test.split("::", 1)[1] if "::" in test else test
