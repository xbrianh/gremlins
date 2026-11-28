#!/usr/bin/env python3
"""Reproducible pinned-baseline/worktree Rust physical-line audit (Python stdlib only).

Run --self-test, then [--write] [--baseline-artifact PATH]. --write writes only
 docs/daemon-session-measurements/{after.txt,report.json}. Exit 1 means the
combined production+test decrease is below 3000 or production does not decrease;
exit 2 means invalid inputs. Lines mean LF
bytes, like wc -l; unterminated source files are rejected, not rounded up.

This is a lexical audit, not rustc: no macro expansion, include! discovery or
feature evaluation. Only literal cfg(test) gates (also stacked attributes) and
inner cfg(test) are excluded. tests/ directories are wholly excluded. Ordinary
external modules, inline module nesting, and literal #[path] are resolved within
the two measured roots. Unresolved/ambiguous test module edges fail closed.
Comments/blank lines outside excluded physical spans remain production. A line
shared by production and a test span is excluded in full and visible in JSON.
"""
import argparse
import bisect
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys

ROOTS = ('crates/gremlins-cli/src', 'crates/gremlins/src/executor/supervisor')
REPO = Path(__file__).resolve().parents[1]
OUT = REPO / 'docs/daemon-session-measurements'


def git(*args):
    return subprocess.check_output(['git', '-C', str(REPO), *args])


def sha(data):
    return hashlib.sha256(data).hexdigest()


def lex(text):
    """Opaque literals/comments; token triples are text, start, end offsets."""
    result, i = [], 0
    while i < len(text):
        start = i
        if text[i].isspace():
            i += 1
            continue
        if text.startswith('//', i):
            end = text.find('\n', i)
            i = len(text) if end < 0 else end
            continue
        if text.startswith('/*', i):
            depth, i = 1, i + 2
            while depth and i < len(text):
                if text.startswith('/*', i):
                    depth, i = depth + 1, i + 2
                elif text.startswith('*/', i):
                    depth, i = depth - 1, i + 2
                else:
                    i += 1
            if depth:
                raise ValueError('unterminated block comment')
            continue
        raw = re.match(r'(?:br|cr|r)(#*)"', text[i:])
        if raw:
            close = '"' + raw[1]
            end = text.find(close, i + raw.end())
            if end < 0:
                raise ValueError('unterminated raw string')
            i = end + len(close)
        elif re.match(r'(?:b|c)?"', text[i:]):
            i += 2 if text[i] != '"' else 1
            while i < len(text) and text[i] != '"':
                i += 2 if text[i] == '\\' else 1
            if i >= len(text):
                raise ValueError('unterminated string')
            i += 1
        else:
            char = re.match(r"(?:b)?'(?:\\(?:u\{[0-9a-fA-F_]+\}|x[0-9a-fA-F]{2}|[^\n])|[^'\\\n])'", text[i:])
            word = re.match(r'(?:r#)?[A-Za-z_][A-Za-z_0-9]*', text[i:])
            if char:
                i += char.end()
            elif word:
                i += word.end()
            else:
                i += 1
        result.append((text[start:i], start, i))
    return result


def analyze(data, path):
    if data and not data.endswith(b'\n'):
        raise ValueError(f'{path}: missing final newline')
    text = data.decode('utf-8')
    ts = lex(text)
    pairs, stack = {}, []
    for i, (s, _, _) in enumerate(ts):
        if s in ('(', '[', '{'):
            stack.append(i)
        elif s in (')', ']', '}'):
            if not stack or ts[stack[-1]][0] != {')': '(', ']': '[', '}': '{'}[s]:
                raise ValueError(f'{path}: mismatched delimiter at offset {ts[i][1]}')
            j = stack.pop()
            pairs[j] = i
    if stack:
        raise ValueError(f'{path}: unclosed delimiter')
    spans, modules = [], []
    source = PurePosixPath(path)
    directory = source.parent if source.name in ('main.rs', 'lib.rs', 'mod.rs') else source.with_suffix('')

    def walk(lo, hi, folder, attr_base):
        i = lo
        while i < hi:
            start, attrs, inner = i, [], False
            while i + 1 < hi and ts[i][0] == '#':
                j = i + 1
                is_inner = ts[j][0] == '!'
                if is_inner:
                    j += 1
                if j >= hi or ts[j][0] != '[':
                    break
                end = pairs[j]
                attrs.append([t[0] for t in ts[j + 1:end]])
                inner = inner or is_inner
                i = end + 1
            gated = ['cfg', '(', 'test', ')'] in attrs
            if inner:
                if gated:
                    spans.append((0 if lo == 0 else ts[lo - 1][2],
                                  len(text) if hi == len(ts) else ts[hi][1], 'inner cfg(test)'))
                continue
            if i >= hi:
                break
            # An attribute belongs to the complete following item. Skip nested
            # parentheses/brackets while seeking its body or semicolon.
            if gated:
                k = i
                while k < hi and ts[k][0] not in ('{', ';', ','):
                    k = pairs[k] + 1 if ts[k][0] in ('(', '[') else k + 1
                if k >= hi:
                    raise ValueError(f'{path}: attribute without bounded item')
                end = pairs[k] if ts[k][0] == '{' else k
                if gated:
                    spans.append((ts[start][1], ts[end][2], 'cfg(test) item'))
            # Recognize modules after visibility and other item qualifiers.
            j = i
            if ts[j][0] == 'pub':
                j += 1
                if j < hi and ts[j][0] == '(':
                    j = pairs[j] + 1
            if j + 2 < hi and ts[j][0] == 'mod' and ts[j + 2][0] in (';', '{'):
                name = ts[j + 1][0].removeprefix('r#')
                explicit = None
                for attr in attrs:
                    if attr[:2] == ['path', '=']:
                        if len(attr) != 3:
                            raise ValueError(f'{path}: unsupported path attribute')
                        literal = attr[2]
                        if literal.startswith('r'):
                            a, b = literal.find('"'), literal.rfind('"')
                            explicit = literal[a + 1:b]
                        else:
                            explicit = json.loads(literal)
                if ts[j + 2][0] == ';':
                    candidates = [str(attr_base / explicit)] if explicit is not None else [str(folder / (name + '.rs')), str(folder / name / 'mod.rs')]
                    modules.append((ts[j][1], [os.path.normpath(p) for p in candidates]))
                    i = j + 3
                else:
                    end = pairs[j + 2]
                    child = attr_base / explicit if explicit is not None else folder / name
                    walk(j + 3, end, child, child)
                    i = end + 1
            elif ts[i][0] in ('{', '(', '['):
                end = pairs[i]
                walk(i + 1, end, folder, attr_base)
                i = end + 1
            else:
                i += 1

    walk(0, len(ts), directory, source.parent)
    return text, spans, modules


def measure(files):
    parsed = {p: analyze(data, p) for p, data in sorted(files.items())}
    whole = {p: 'tests directory' for p in files if 'tests' in PurePosixPath(p).parts}
    changed = True
    while changed:
        changed = False
        for p, (_, spans, modules) in parsed.items():
            for offset, candidates in modules:
                if p not in whole and not any(a <= offset < b for a, b, _ in spans):
                    continue
                found = [q for q in candidates if q in files]
                if len(found) != 1:
                    raise ValueError(f'{p}: test module must resolve exactly once: {candidates}')
                q = found[0]
                if q not in whole:
                    whole[q] = f'test module closure from {p}'
                    changed = True
    rows = {}
    for p, (text, spans, _) in parsed.items():
        if p in whole:
            spans = [(0, len(text), whole[p])]
        starts = [0] + [m.end() for m in re.finditer('\n', text)]
        excluded, audit = set(), []
        for a, b, reason in sorted(set(spans)):
            if a == b:
                continue
            first = bisect.bisect_right(starts, a)
            last = bisect.bisect_right(starts, b - 1)
            excluded.update(range(first, last + 1))
            audit.append(dict(start_line=first, end_line=last, start_character_offset=a,
                              end_character_offset=b, reason=reason,
                              sha256=sha(text[a:b].encode('utf-8'))))
        raw = files[p].count(b'\n')
        rows[p] = dict(raw=raw, production=raw - len(excluded), test=len(excluded),
                       sha256=sha(files[p]), excluded_spans=audit)
    return rows


def baseline(head):
    paths = git('ls-tree', '-r', '--name-only', '-z', head, '--', *ROOTS).decode().split('\0')
    return {p: git('show', f'{head}:{p}') for p in sorted(paths) if p.endswith('.rs')}


def worktree():
    return {p.relative_to(REPO).as_posix(): p.read_bytes()
            for root in ROOTS for p in sorted((REPO / root).rglob('*.rs')) if p.is_file()}


def validate_artifact(path, files):
    actual, total = {}, None
    for line in path.read_text().splitlines():
        match = re.fullmatch(r'\s*(\d+)\s+(.+?)\s*', line)
        if not match:
            raise ValueError(f'invalid wc row: {line!r}')
        count, name = int(match[1]), match[2]
        if name == 'total':
            if total is not None:
                raise ValueError('duplicate artifact total')
            total = count
        else:
            if name in actual:
                raise ValueError(f'duplicate artifact path: {name}')
            actual[name] = count
    expected = {p: b.count(b'\n') for p, b in files.items()}
    if actual != expected or (total is not None and total != sum(expected.values())):
        missing, extra = sorted(expected.keys() - actual.keys()), sorted(actual.keys() - expected.keys())
        wrong = {p: [actual[p], expected[p]] for p in actual.keys() & expected.keys() if actual[p] != expected[p]}
        raise ValueError(f'baseline artifact differs from HEAD: missing={missing}, extra={extra}, counts={wrong}, total={total}')


def totals(rows, root=''):
    return {k: sum(r[k] for p, r in rows.items() if not root or p.startswith(root + '/'))
            for k in ('raw', 'production', 'test')}


def size_gate(before, after):
    combined_decrease = before['raw'] - after['raw']
    production_delta = after['production'] - before['production']
    return dict(combined_decrease=combined_decrease, production_delta=production_delta,
                production_decrease=-production_delta, required_combined_decrease=3000,
                passed=combined_decrease >= 3000 and production_delta < 0)


def self_test():
    def row(text):
        return measure({'src/lib.rs': text.encode()})['src/lib.rs']
    assert row('fn f() {}\n')['production'] == 1
    assert row('#[allow(dead_code)]\n#[cfg(test)]\n#[ignore]\nfn t() { }\nfn p() {}\n')['test'] == 4
    assert row('/* nested /* #[cfg(test)] { */ } */\nfn f() { let s = br###"} /*"###; let c = b\'}\'; }\n')['test'] == 0
    assert row('fn f<\'a>(x: &\'a str) { let x = "\\\"}"; let c = \'\\u{7d}\'; }\n')['raw'] == 1
    assert row('#![cfg(test)]\nfn t() {}\n')['test'] == 2
    assert row('mod m {\n#![cfg(test)]\nfn t() {}\n}\nfn p() {}\n')['test'] == 3
    assert row('// header\n#![cfg(test)]\nfn t() {}\n\n')['production'] == 0
    files = {'src/lib.rs': b'#[cfg(test)]\nmod outer { mod child; }\n',
             'src/outer/child.rs': b'mod helper;\n',
             'src/outer/child/helper.rs': b'fn helper() {}\n'}
    assert all(r['production'] == 0 for r in measure(files).values())
    files = {'src/lib.rs': b'mod outer { #[path = "helper.rs"] #[cfg(test)] mod t; }\n',
             'src/outer/helper.rs': b'fn t() {}\n', 'src/tests/data.rs': b'fn t() {}\n'}
    assert measure(files)['src/outer/helper.rs']['test'] == 1
    for bad in ('fn f() {]\n', 'fn f() {\n', '/*\n', 'let s = r##"x"#;\n', 'let s = "x\n', 'fn f() {}'):
        try:
            row(bad)
        except ValueError:
            pass
        else:
            raise AssertionError(f'accepted malformed input: {bad!r}')
    try:
        measure({'src/lib.rs': b'#[cfg(test)] mod absent;\n'})
    except ValueError:
        pass
    else:
        raise AssertionError('unresolved test module accepted')
    before = dict(raw=10000, production=5000)
    assert size_gate(before, dict(raw=2593, production=4271))['passed']
    assert size_gate(before, dict(raw=7000, production=4999))['passed']
    assert not size_gate(before, dict(raw=7001, production=2000))['passed']
    assert not size_gate(before, dict(raw=7000, production=5000))['passed']
    assert not size_gate(before, dict(raw=7000, production=5001))['passed']
    assert size_gate(before, dict(raw=7000, production=4999))['production_delta'] == -1
    print('self-test: passed')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline', default='95208628ec40062df02c46e8832eed26bfd4cd94',
                        help='original baseline commit (validated against before.txt)')
    parser.add_argument('--write', action='store_true')
    parser.add_argument('--self-test', action='store_true')
    parser.add_argument('--baseline-artifact', type=Path, default=OUT / 'before.txt')
    args = parser.parse_args()
    if args.self_test:
        self_test()
        return 0
    head = git('rev-parse', 'HEAD').decode().strip()
    baseline_commit = git('rev-parse', '--verify', args.baseline + '^{commit}').decode().strip()
    before, after = baseline(baseline_commit), worktree()
    artifact = args.baseline_artifact.read_bytes()
    validate_artifact(args.baseline_artifact, before)
    old, new = measure(before), measure(after)
    summary = {'before': totals(old), 'after': totals(new)}
    gate = size_gate(summary['before'], summary['after'])
    report = dict(schema_version=1, head=head, baseline_commit=baseline_commit, roots=list(ROOTS), line_policy='LF count; final newline required',
                  baseline_artifact_sha256=sha(artifact), before=old, after=new,
                  totals=summary, by_root={r: {'before': totals(old, r), 'after': totals(new, r)} for r in ROOTS},
                  **gate,
                  limitations=__doc__.split('This is a lexical audit,')[1].strip())
    if after != worktree() or head != git('rev-parse', 'HEAD').decode().strip() or artifact != args.baseline_artifact.read_bytes():
        raise ValueError('inputs changed during audit; retry')
    if args.write:
        OUT.mkdir(parents=True, exist_ok=True)
        wc = ''.join(f'{r["raw"]:8d} {p}\n' for p, r in sorted(new.items()))
        (OUT / 'after.txt').write_text(wc + f'{totals(new)["raw"]:8d} total\n')
        (OUT / 'report.json').write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
    print(json.dumps({**summary, 'by_root': report['by_root'], **gate}, indent=2, sort_keys=True))
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (ValueError, OSError, UnicodeError, subprocess.CalledProcessError) as error:
        print(f'audit error: {error}', file=sys.stderr)
        sys.exit(2)
