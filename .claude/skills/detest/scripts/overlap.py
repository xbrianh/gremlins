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


def analyse(coverage: dict[str, frozenset[str]]) -> dict:
    reached = {t: lines for t, lines in coverage.items() if lines}
    index: dict[str, set[str]] = defaultdict(set)
    for test, lines in reached.items():
        for line in lines:
            index[line].add(test)
    weight = {line: math.log(len(reached) / len(tests)) for line, tests in index.items()}
    neighbours = [n for t in reached if (n := _nearest(t, reached, index, weight))]
    return {
        "no_production_lines": sorted(t for t, lines in coverage.items() if not lines),
        "clusters": _clusters(neighbours),
        "partial": sorted((n for n in neighbours if n.relation == "partial"),
                          key=lambda n: (-n.containment, n.test)),
    }


def _nearest(test: str, reached, index, weight) -> Neighbour | None:
    lines = reached[test]
    rarest = min(len(index[l]) for l in lines)
    candidates = set().union(*(index[l] for l in lines if len(index[l]) == rarest)) - {test}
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


def _clusters(neighbours: list[Neighbour]) -> list[dict]:
    parent: dict[str, str] = {}

    def find(t: str) -> str:
        while parent.setdefault(t, t) != t:
            t = parent[t]
        return t

    dominated = [n for n in neighbours if n.relation != "partial"]
    for n in dominated:
        parent[find(n.test)] = find(n.neighbour)
    groups: dict[str, list[Neighbour]] = defaultdict(list)
    for n in dominated:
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
