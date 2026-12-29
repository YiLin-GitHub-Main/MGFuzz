#!/usr/bin/env python3
"""P7.3 Step 0.4: per-role sharded coverage collection and filtered equivalence."""
from __future__ import annotations

import json
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

from p71_coverage import (TOOLS, SRC, MONGOD, parse_lcov_features,
                          parse_function_starts)
import p3_coverage
from p73_sharded import MONGOS
from p73_step1_classification import (CLASSES as SIX_CLASSES,
                                       classify_all, class_counts,
                                       function_map)
IGNORE = '(/src/third_party/|/external/)'
PATH_EQUIV = f'src/mongo,{ROOT / "upstream/mongo/src/mongo"}'

EXCLUDE_FILES = {'db/transaction/transaction_operations_bm.cpp'}
TARGET_PATTERNS = [
    'db/s/transaction_coordinator*',
    'db/s/server_transaction_coordinators_metrics*',
    'db/s/single_transaction_coordinator_stats*',
    'db/s/txn_two_phase_commit_cmds.cpp',
    'db/s/cluster_commit_transaction_cmd_d.cpp',
    'db/s/cluster_abort_transaction_cmd_d.cpp',
    'db/transaction/transaction_participant*',
    'db/transaction/transaction_operations*',
    'db/transaction/transaction_api*',
    'db/transaction/transaction_history_iterator*',
    'db/transaction/session_catalog_mongod_transaction_interface_impl*',
    'db/commands/txn_cmds.cpp',
    's/transaction_router*',
    's/router_transactions_*',
    's/multi_statement_transaction_requests_sender*',
]


def is_test(path):
    name = Path(path).name
    return ('_test.cpp' in name or '_test.h' in name or '_test_fixture' in name)


def target_files():
    files = set()
    for pat in TARGET_PATTERNS:
        for p in SRC.glob(pat):
            if p.is_file():
                rel = str(p.relative_to(SRC))
                if not is_test(rel) and rel not in EXCLUDE_FILES:
                    files.add(rel)
    if not files:
        # The upstream source tree is intentionally not part of the code
        # release.  Fall back to the frozen target-54 file contract.
        contract = ROOT / 'config/target54_files.json'
        if contract.exists():
            files = set(json.loads(contract.read_text())['files'])
    return sorted(files)


def target_abs():
    return [str(SRC / f) for f in target_files()]


def b_path(f):
    return f[2:].rsplit(':', 3)[0] if isinstance(f, str) and f.startswith('B:') else ''


def family_counts(B):
    out = {
        'coordinator': 0, 'coordinator_commands': 0, 'participant': 0,
        'txn_commands': 0, 'mongos_router': 0,
    }
    for f in B:
        p = b_path(f)
        if (p.startswith('db/s/transaction_coordinator')
                or p.startswith('db/s/server_transaction_coordinators_metrics')
                or p.startswith('db/s/single_transaction_coordinator_stats')):
            out['coordinator'] += 1
        if p in ('db/s/txn_two_phase_commit_cmds.cpp',
                 'db/s/cluster_commit_transaction_cmd_d.cpp',
                 'db/s/cluster_abort_transaction_cmd_d.cpp'):
            out['coordinator_commands'] += 1
        if (p.startswith('db/transaction/transaction_participant')
                or p.startswith('db/transaction/transaction_operations')
                or p.startswith('db/transaction/transaction_api')
                or p.startswith('db/transaction/transaction_history_iterator')
                or p.startswith('db/transaction/session_catalog_mongod_transaction_interface_impl')):
            out['participant'] += 1
        if p == 'db/commands/txn_cmds.cpp':
            out['txn_commands'] += 1
        if (p.startswith('s/transaction_router')
                or p.startswith('s/router_transactions_')
                or p.startswith('s/multi_statement_transaction_requests_sender')):
            out['mongos_router'] += 1
    return out


def export_lcov(binary, profdata, lcov, filtered=True, targets=None):
    cmd = [str(TOOLS / 'llvm-cov'), 'export', str(binary), '-format=lcov',
           '-instr-profile=' + str(profdata),
           '-ignore-filename-regex=' + IGNORE]
    if filtered:
        cmd += ['-path-equivalence=' + PATH_EQUIV,
                *[str(t) for t in (targets or target_abs())]]
    t0 = time.monotonic()
    with open(lcov, 'wb') as f:
        p = subprocess.run(cmd, stdout=f, stderr=subprocess.PIPE, timeout=900)
    if p.returncode != 0:
        raise RuntimeError(p.stderr.decode(errors='replace')[-2000:])
    return round(time.monotonic() - t0, 3)


def parse_B(lcov):
    with open(lcov, errors='replace') as f:
        _, B, totals = parse_lcov_features(f, SRC)
    return B, totals


def collect_role(role, binary, profraws, outdir, full_equiv=False, keep=False):
    outdir = Path(outdir); outdir.mkdir(parents=True, exist_ok=True)
    files = [Path(x) for x in profraws if Path(x).exists()]
    summary = {'role': role, 'binary': str(binary), 'profraw_count': len(files),
               'target_file_count': len(target_files()),
               'target_files': target_files()}
    if not files:
        summary['error'] = 'no profraws'
        (outdir / 'summary.json').write_text(json.dumps(summary, indent=2))
        return summary
    profdata = outdir / 'union.profdata'
    t0 = time.monotonic()
    merge_t = p3_coverage.merge_profiles(TOOLS, files, profdata)
    lcov = outdir / 'coverage.lcov'
    export_t = export_lcov(binary, profdata, lcov, filtered=True)
    B, totals = parse_B(lcov)
    fn_records = parse_function_starts(lcov)
    fn_map = function_map(fn_records)
    B_classes = classify_all(B, fn_map)
    (outdir / 'B_features.json').write_text(json.dumps(sorted(B)))
    (outdir / 'function_starts.json').write_text(json.dumps(fn_records))
    (outdir / 'B_classes.json').write_text(json.dumps(B_classes, indent=2))
    idl_files = [f for f in target_files() if f.endswith('.idl')]
    idl_branch_counts = {f: sum(1 for x in B if b_path(x) == f)
                         for f in idl_files}
    summary.update({
        'B_count': len(B), 'totals': totals,
        'family_counts': family_counts(B),
        'class_counts': class_counts(B, fn_map),
        'six_class_counts': class_counts(B, fn_map),
        'six_classes': list(SIX_CLASSES),
        'idl_branch_counts': idl_branch_counts,
        'idl_nonzero': {f: n for f, n in idl_branch_counts.items() if n},
        'excluded_filter_files': sorted(EXCLUDE_FILES),
        'merge_seconds': merge_t, 'filtered_export_seconds': export_t,
        'merge_wall_seconds': round(time.monotonic() - t0, 3),
    })
    equiv = None
    if full_equiv:
        full_lcov = outdir / 'full.lcov'
        full_t = export_lcov(binary, profdata, full_lcov, filtered=False)
        full_B, full_totals = parse_B(full_lcov)
        tpaths = set(target_files())
        restricted = {f for f in full_B if b_path(f) in tpaths}
        diff = B ^ restricted
        equiv = {
            'full_B_total': len(full_B),
            'filtered_B_total': len(B),
            'full_restricted_to_targets': len(restricted),
            'symmetric_diff': len(diff),
            'diff_sample': sorted(diff)[:20],
            'full_export_seconds': full_t,
            'filtered_export_seconds': export_t,
            'speedup': round(full_t / export_t, 3) if export_t else None,
        }
        full_lcov.unlink(missing_ok=True)
    summary['equivalence'] = equiv
    (outdir / 'summary.json').write_text(json.dumps(summary, indent=2, default=str))
    lcov.unlink(missing_ok=True)
    profdata.unlink(missing_ok=True)
    if not keep:
        for f in files:
            f.unlink(missing_ok=True)
    return summary
