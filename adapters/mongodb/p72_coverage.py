#!/usr/bin/env python3
"""P7.2 coverage collection: 7 dirs + explicit db/commands/txn_cmds.cpp.

Four-dimensional classification is applied per branch feature:
  txn_core, shared_recovery, aux, test_scaffold.
"""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

from p71_coverage import (TOOLS, MONGOD, SRC, TARGET_DIRS as TARGET_DIRS_7,
                          parse_function_starts)

sys.path.insert(0, str(ROOT / 'scripts/joint'))
from branch_definition import parse_lcov_features  # noqa: E402

EXTRA_FILE = 'db/commands/txn_cmds.cpp'
COLLECTION_TARGETS = list(TARGET_DIRS_7) + [EXTRA_FILE]
TARGET_ABS = [str(SRC / x) for x in COLLECTION_TARGETS]
IGNORE = '(/src/third_party/|/external/)'
PATH_EQUIV = f'src/mongo,{ROOT / "upstream/mongo/src/mongo"}'
CLASSES = ('txn_core', 'write_path_support', 'shared_recovery', 'aux',
           'test_scaffold')

FAILPOINT_CONTEXT_TOKENS = (
    'shouldfail', 'failpoint', 'waitwhilefailpoint', 'pausewhileset',
    'configurefailpoint', 'onprimarytransactionalwrite',
    'participantreturnnetworkerror', 'hangbefore', 'hangafterlogging',
)
FAILPOINT_FUNCTION_TOKENS = (
    'participantreturnnetworkerror', 'hangbeforecommitingtxn',
    'hangbeforeabortingtxn', 'hangafterloggingapplyops',
    'onprimarytransactionalwrite', 'mongo_fail_point',
)
AUX_FUNCTION_TOKENS = (
    'operator<<', 'tostring', 'stringbuilder', 'logv2', 'stats', 'metrics',
    'opdebug', 'profile', 'diagnostic', 'serializer', 'format',
)


def b_path(feature):
    return feature[2:].rsplit(':', 3)[0] if isinstance(feature, str) and feature.startswith('B:') else ''


def b_line(feature):
    if isinstance(feature, str) and feature.startswith('B:'):
        parts = feature.rsplit(':', 3)
        if len(parts) == 4 and parts[1].isdigit():
            return int(parts[1])
    return None


def filtered_export(profdata, lcov_out, targets=None, filtered=True):
    cmd = [str(TOOLS / 'llvm-cov'), 'export', str(MONGOD), '-format=lcov',
           '-instr-profile=' + str(profdata), '-ignore-filename-regex=' + IGNORE]
    if filtered:
        cmd += ['-path-equivalence=' + PATH_EQUIV,
                *[str(t) for t in (targets or TARGET_ABS)]]
    with open(lcov_out, 'wb') as f:
        p = subprocess.run(cmd, stdout=f, stderr=subprocess.PIPE, timeout=600)
    if p.returncode != 0:
        raise RuntimeError(p.stderr.decode(errors='replace')[-2000:])
    return p


def _function_starts_from_records(records):
    by_path = {}
    for rec in records:
        by_path.setdefault(rec['path'], {})[int(rec['line'])] = rec['function']
    return {p: sorted(d.items()) for p, d in by_path.items()}


def _resolve(fn_map, path, line):
    starts = fn_map.get(path)
    if not starts:
        return None, None
    best = None
    for start, name in starts:
        if start <= line:
            best = (start, name)
        else:
            break
    return best if best else (None, None)


def _source_lines(path, cache):
    if path not in cache:
        p = SRC / path
        cache[path] = p.read_text(errors='replace').splitlines() if p.exists() else []
    return cache[path]


def _context(lines, line, before=5, after=3):
    if not line:
        return ''
    lo = max(1, line - before)
    hi = min(len(lines), line + after)
    return '\n'.join(lines[lo - 1:hi]).lower()


def classify_feature(feature, fn_map, source_cache):
    path = b_path(feature)
    line = b_line(feature) or 0
    start, fn = _resolve(fn_map, path, line)
    fn_low = (fn or '').lower()
    lines = _source_lines(path, source_cache)
    context = _context(lines, line, before=1, after=2)

    # Test scaffolding takes precedence over every other class.
    fn_start_context = _context(lines, start, before=5, after=0) if start else ''
    lambda_like = ('operator()' in fn_low or 'lambda' in fn_low
                   or '_zz' in fn_low)
    if (any(t in fn_low for t in FAILPOINT_FUNCTION_TOKENS)
            or any(t in context for t in FAILPOINT_CONTEXT_TOKENS)
            or (start and lambda_like
                and any(t in fn_start_context for t in FAILPOINT_CONTEXT_TOKENS))):
        return 'test_scaffold'
    if any(t in fn_low for t in FAILPOINT_FUNCTION_TOKENS):
        return 'test_scaffold'

    if path.startswith('db/repl/') or path.startswith('db/storage/'):
        return 'shared_recovery'
    if path == EXTRA_FILE or path.startswith('db/transaction/') or path.startswith('db/session/'):
        if any(t in fn_low for t in AUX_FUNCTION_TOKENS):
            return 'aux'
        if 'transaction_history_iterator' in path:
            return 'aux'
        return 'txn_core'
    if (path.startswith('db/query/write_ops/')
            or path.startswith('db/op_observer/')
            or path.startswith('db/commands/query_cmd/')):
        return 'write_path_support'
    return 'aux'


def module_counts(B):
    out = {d: sum(1 for f in B if b_path(f).startswith(d + '/')) for d in TARGET_DIRS_7}
    out[EXTRA_FILE] = sum(1 for f in B if b_path(f) == EXTRA_FILE)
    return out


def class_counts(B, fn_map, source_cache):
    out = {c: 0 for c in CLASSES}
    for f in B:
        out[classify_feature(f, fn_map, source_cache)] += 1
    return out


def classify_all(B, fn_map):
    cache = {}
    return {f: classify_feature(f, fn_map, cache) for f in sorted(B)}


def overlap_fields(B, freeze):
    if not freeze:
        return {'overlap_with_B_p71_rw_raw': None,
                'overlap_with_B_p71_rw_strict': None}
    raw = set(freeze['raw_baseline']['branch_set'])
    strict = set(freeze['strict_baseline']['strict_core_branch_set'])
    strict_shared = set(freeze['strict_baseline']['shared_recovery_branch_set'])
    return {
        'overlap_with_B_p71_rw_raw': {
            'count': len(B & raw),
            'branch_features': sorted(B & raw),
        },
        'overlap_with_B_p71_rw_strict': {
            'count': len(B & strict),
            'definition': 'B_p71_rw_strict = 92 strict-core branches',
            'branch_features': sorted(B & strict),
        },
        'overlap_with_B_p71_rw_strict_shared_recovery': {
            'count': len(B & strict_shared),
            'branch_features': sorted(B & strict_shared),
        },
    }


def collect_filtered_coverage(rs, profraws, outdir, freeze=None,
                              keep_profdata_path=None, merge_profiles=None,
                              export_filtered=None):
    outdir = Path(outdir); outdir.mkdir(parents=True, exist_ok=True)
    files = [Path(x) for vals in (profraws or {}).values() for x in vals if x]
    if not files:
        return {'error': 'no profraws'}
    profdata = outdir / 'union.profdata'
    merge_t = (merge_profiles or __import__('p3_coverage').merge_profiles)(
        TOOLS, files, profdata)
    lcov = outdir / 'coverage.lcov'
    t0 = __import__('time').monotonic()
    (export_filtered or filtered_export)(profdata, lcov)
    export_t = __import__('time').monotonic() - t0
    with open(lcov, errors='replace') as f:
        L, B, totals = parse_lcov_features(f, SRC)
    fn_records = parse_function_starts(lcov)
    fn_map = _function_starts_from_records(fn_records)
    (outdir / 'function_starts.json').write_text(json.dumps(fn_records))
    (outdir / 'B_features.json').write_text(json.dumps(sorted(B)))
    (outdir / 'features.json').write_text(json.dumps(sorted(L | B)))
    (outdir / 'B_classes.json').write_text(json.dumps(
        classify_all(B, fn_map), indent=2))
    summary = {
        'B_count': len(B), 'L_count': len(L), 'totals': totals,
        'merge_seconds': merge_t, 'filtered_export_seconds': export_t,
        'module_counts': module_counts(B),
        'class_counts': class_counts(B, fn_map, {}),
        'collection_targets': COLLECTION_TARGETS,
        'five_dimension_classes': list(CLASSES),
    }
    summary.update(overlap_fields(B, freeze))
    (outdir / 'summary.json').write_text(json.dumps(summary, indent=2, default=str))
    if keep_profdata_path:
        kp = Path(keep_profdata_path); kp.parent.mkdir(parents=True, exist_ok=True)
        __import__('shutil').copy2(profdata, kp)
        summary['kept_profdata'] = str(kp)
    lcov.unlink(missing_ok=True)
    profdata.unlink(missing_ok=True)
    for f in files:
        f.unlink(missing_ok=True)
    return summary
