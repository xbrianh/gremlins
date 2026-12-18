"""Which tests reach nothing another test doesn't.

A line every test reaches says nothing about a test; a line one test reaches says a lot. Each
line weighs log(N / tests reaching it), and a test's overlap with a neighbour is the share of its
weight the neighbour also reaches. A test's candidate neighbours are the tests that reach its
rarest line: a test missing that line exercises something different.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass


@dataclass
class Neighbour:
    test: str
    neighbour: str
    relation: str  # identical | subset | partial
    containment: float
    own_lines: list[str]


def analyse(coverage: dict[str, frozenset[str]], tests: dict[str, dict]) -> dict:
    reached = {t: lines for t, lines in coverage.items() if lines}
    index: dict[str, set[str]] = defaultdict(set)
    for test, lines in reached.items():
        for line in lines:
            index[line].add(test)
    weight = {line: math.log(len(reached) / len(tests)) for line, tests in index.items()}
    neighbours = [n for t in reached if (n := _nearest(t, reached, index, weight))]
    local = [n for t in reached if (n := _local_container(t, reached, index, weight, tests))]
    return {
        "no_production_lines": sorted(t for t, lines in coverage.items() if not lines),
        "clusters": _clusters(local),
        "contained_elsewhere": [n for n in neighbours if n.relation != "partial"
                                and _elsewhere(n, tests)],
        "cost_ranking": _cost_ranking(coverage, neighbours, weight, tests),
        "partial": sorted((n for n in neighbours if n.relation == "partial"),
                          key=lambda n: (-n.containment, n.test)),
    }


def _candidates(test: str, reached, index) -> set[str]:
    lines = reached[test]
    rarest = min(len(index[l]) for l in lines)
    return set().union(*(index[l] for l in lines if len(index[l]) == rarest)) - {test}


def _local_container(test: str, reached, index, weight, tests) -> Neighbour | None:
    file = tests.get(test, {}).get("file")
    if file is None:
        return None
    lines = reached[test]
    candidates = [c for c in _candidates(test, reached, index)
                  if tests.get(c, {}).get("file") == file and lines <= reached[c]]
    if not candidates:
        return None
    best = max(candidates, key=lambda c: (-len(reached[c]), c))
    return _neighbour(test, best, lines, reached[best], weight, sum(weight[l] for l in lines))


def _nearest(test: str, reached, index, weight) -> Neighbour | None:
    lines = reached[test]
    candidates = _candidates(test, reached, index)
    total = sum(weight[l] for l in lines)
    if not candidates:
        return None
    best = max(candidates, key=lambda c: (_containment(lines, reached[c], weight, total),
                                          lines <= reached[c], -len(reached[c]), c))
    return _neighbour(test, best, lines, reached[best], weight, total)


def _containment(lines, other, weight, total) -> float:
    return 1.0 if total == 0 else sum(weight[l] for l in lines & other) / total


def _neighbour(test, best, lines, other, weight, total) -> Neighbour:
    relation = "identical" if lines == other else "subset" if lines < other else "partial"
    return Neighbour(test, best, relation, round(_containment(lines, other, weight, total), 3),
                     sorted(lines - other))


def _elsewhere(n: Neighbour, tests: dict[str, dict]) -> bool:
    return (n.test in tests and n.neighbour in tests
            and tests[n.test]["file"] != tests[n.neighbour]["file"])


def _cost_ranking(coverage, neighbours, weight, tests) -> list[dict]:
    nearest = {n.test: n for n in neighbours}
    ranking = []
    for test, lines in coverage.items():
        n = nearest.get(test)
        own = set(n.own_lines) if n else lines
        total = sum(weight[l] for l in lines)
        added = (sum(weight[l] for l in own) / total if total else
                 len(own) / len(lines) if lines else 0.0)
        body = tests.get(test, {}).get("body_lines")
        ranking.append({"test": test, "neighbour": n.neighbour if n else None,
                        "body_lines": body, "added_share": added,
                        "added_lines": len(own)})
    return sorted(ranking, key=lambda r: (
        (True, False, 0, r["test"]) if r["body_lines"] is None else
        (False, r["added_lines"] != 0,
         r["added_share"] / max(1, r["body_lines"]) if r["added_lines"] else
         -r["body_lines"], r["test"])))


def _clusters(neighbours: list[Neighbour]) -> list[dict]:
    parent: dict[str, str] = {}

    def find(t: str) -> str:
        while parent.setdefault(t, t) != t:
            t = parent[t]
        return t

    for n in neighbours:
        parent[find(n.test)] = find(n.neighbour)
    groups: dict[str, list[Neighbour]] = defaultdict(list)
    for n in neighbours:
        groups[find(n.test)].append(n)
    clusters = [_cluster(members) for members in groups.values()]
    return sorted(clusters, key=lambda c: (-len(c["tests"]), c["tests"][0]))


def _cluster(members: list[Neighbour]) -> dict:
    tests = sorted({n.test for n in members} | {n.neighbour for n in members})
    covered_by = {n.test: (n.relation, n.neighbour) for n in members}
    return {
        "tests": tests,
        "roots": [t for t in tests if t not in covered_by or covered_by[t][0] == "identical"],
        "relations": {t: {"relation": r, "of": o} for t, (r, o) in sorted(covered_by.items())},
    }
