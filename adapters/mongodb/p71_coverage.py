#!/usr/bin/env python3
"""P7.1 7-directory filtered coverage collection and pure-B parsing."""
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MONGOD = ROOT / 'upstream/mongo/bazel-bin/src/mongo/db/mongod'
TOOLS = Path(os.environ.get('P74_LLVM_BIN', ROOT / 'build/llvm/bin'))
SRC = ROOT / 'upstream/mongo/src/mongo'
sys.path.insert(0, str(ROOT / 'scripts/joint'))
from branch_definition import parse_lcov_features
import p3_coverage

TARGET_DIRS = [
    'db/session', 'db/transaction', 'db/query/write_ops', 'db/op_observer',
    'db/commands/query_cmd', 'db/repl', 'db/storage',
]
TARGET_ABS = [str(ROOT / 'upstream/mongo/src/mongo' / d) for d in TARGET_DIRS]
TARGET_PREFIXES = {d + '/': d + '/' for d in TARGET_DIRS}


def b_path(f):
    return f[2:].rsplit(':', 3)[0] if isinstance(f, str) and f.startswith('B:') else ''


def module_counts(B):
    return {d: sum(1 for f in B if b_path(f).startswith(d + '/'))
            for d in TARGET_DIRS}


def filtered_export(profdata, lcov_out):
    cmd = [str(TOOLS / 'llvm-cov'), 'export', str(MONGOD), '-format=lcov',
           '-instr-profile=' + str(profdata),
           '-ignore-filename-regex=(/src/third_party/|/external/)',
           f'-path-equivalence=src/mongo,{ROOT / "upstream/mongo/src/mongo"}',
           *TARGET_ABS]
    with open(lcov_out, 'wb') as f:
        p = subprocess.run(cmd, stdout=f, stderr=subprocess.PIPE, timeout=300)
    if p.returncode != 0:
        raise RuntimeError(p.stderr.decode(errors='replace')[-2000:])
    return p


def parse_function_starts(lcov_path):
    """Extract FN start-line -> function-name records from an LCOV file.

    llvm-cov emits `FN:<line>,<name>` (some newer LCOV variants add an end
    line).  Function names may contain commas, so only the leading fields are
    split.  The path is normalized exactly like branch features.
    """
    records = []
    filename = None
    with open(lcov_path, errors='replace') as f:
        for line in f:
            if line.startswith('SF:'):
                from branch_definition import normalize_source
                filename = normalize_source(line[3:].strip(), SRC)
                continue
            if not filename or not line.startswith('FN:'):
                continue
            rest = line[3:].strip()
            head, sep, tail = rest.partition(',')
            if not sep or not head.isdigit():
                continue
            # Support `FN:<start>,<end>,<name>` as well as `FN:<start>,<name>`.
            if ',' in tail:
                maybe_end, _, tail_name = tail.partition(',')
                if maybe_end.isdigit():
                    tail = tail_name
            records.append({'path': filename, 'line': int(head), 'function': tail})
    return records


def collect_filtered_coverage(rs, profraws, outdir, keep_profdata_path=None):
    outdir = Path(outdir); outdir.mkdir(parents=True, exist_ok=True)
    files = [Path(x) for vals in (profraws or {}).values() for x in vals if x]
    if not files:
        return {'error': 'no profraws'}
    profdata = outdir / 'union.profdata'
    merge_t = p3_coverage.merge_profiles(TOOLS, files, profdata)
    lcov = outdir / 'coverage.lcov'
    t0 = __import__('time').monotonic()
    filtered_export(profdata, lcov)
    export_t = __import__('time').monotonic() - t0
    with open(lcov, errors='replace') as f:
        L, B, totals = parse_lcov_features(f, SRC)
    fn_records = parse_function_starts(lcov)
    (outdir / 'function_starts.json').write_text(json.dumps(fn_records))
    (outdir / 'B_features.json').write_text(json.dumps(sorted(B)))
    (outdir / 'features.json').write_text(json.dumps(sorted(L | B)))
    summary = {'B_count': len(B), 'L_count': len(L), 'totals': totals,
               'merge_seconds': merge_t, 'filtered_export_seconds': export_t,
               'module_counts': module_counts(B),
               'target_dirs': TARGET_DIRS}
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
