#!/usr/bin/env python3
"""P3 coverage extraction: fast function-level signal + slow source-location metric.

- merge_profiles():    llvm-profdata merge -sparse (cheap; ~6s)
- fast_features():     llvm-profdata show --all-functions --counts (very cheap;
                       function-name keys only; used for per-iteration retention)
- source_features():   llvm-cov export -> LCOV -> source line/branch locations
                       (the P1 metric; expensive ~73s; used at checkpoints and
                       final reporting, NOT per iteration)

The two metrics are deliberately distinct and must not be conflated: fast
function features drive queue retention; source features remain the official
coverage metric.
"""
import json, subprocess, time
from pathlib import Path


def merge_profiles(tools, profiles, out_profdata):
    out_profdata = Path(out_profdata)
    out_profdata.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()
    subprocess.run([str(tools / 'llvm-profdata'), 'merge', '-sparse',
                    *[str(p) for p in profiles], '-o', str(out_profdata)],
                   check=True, timeout=120)
    return time.monotonic() - t0


def fast_features(tools, profdata):
    """Return (set of 'F:<function>' keys with count>0, elapsed)."""
    t0 = time.monotonic()
    out = subprocess.run([str(tools / 'llvm-profdata'), 'show',
                          '--all-functions', '--counts', str(profdata)],
                         check=True, capture_output=True, text=True, timeout=60)
    elapsed = time.monotonic() - t0
    feats = set()
    for line in out.stdout.splitlines():
        # Function entries are the 2-space-indented lines ending with ':';
        # their per-function detail (Hash/Counters/Function count/Block counts)
        # is indented 4 spaces, and the 'Counters:' header has no indentation.
        if line.startswith('  ') and not line.startswith('    '):
            name = line.strip()
            if name.endswith(':') and name != 'Counters:':
                feats.add('F:' + name[:-1])
    return feats, elapsed


def source_features(binary, profiles, tools, output, source_root):
    """Full P1 source-location metric. Returns dict with features, totals, timings."""
    output.mkdir(parents=True, exist_ok=True)
    t = {}
    merged = output / 'coverage.profdata'
    t['merge'] = merge_profiles(tools, profiles, merged)
    trace = output / 'coverage.lcov'
    t0 = time.monotonic()
    with trace.open('wb') as f:
        subprocess.run([str(tools / 'llvm-cov'), 'export', str(binary),
                        '-format=lcov', '-instr-profile=' + str(merged),
                        '-ignore-filename-regex=(/src/third_party/|/external/)'],
                       check=True, stdout=f, timeout=180)
    t['export'] = time.monotonic() - t0
    t0 = time.monotonic()
    features = set()
    totals = {'lines': 0, 'branches': 0}
    filename = None
    source_root = str(Path(source_root).resolve()) + '/'
    mongo_tree = source_root.endswith('/src/mongo/')
    with trace.open() as f:
        for line in f:
            if line.startswith('SF:'):
                path = line[3:].strip()
                filename = path[len(source_root):] if path.startswith(source_root) else None
                if filename is None and mongo_tree:
                    normalized = '/' + path
                    marker = '/src/mongo/'
                    if marker in normalized:
                        filename = ('generated/' if path.startswith('bazel-out/') else '') + \
                                   normalized.split(marker, 1)[1]
            elif filename and line.startswith('DA:'):
                row, count, *_ = line[3:].strip().split(',')
                totals['lines'] += 1
                if int(count) > 0:
                    features.add(f'L:{filename}:{row}')
            elif filename and line.startswith('BRDA:'):
                row, block, branch, count = line[5:].strip().split(',')
                totals['branches'] += 1
                if count != '-' and int(count) > 0:
                    features.add(f'B:{filename}:{row}:{block}:{branch}')
    t['parse'] = time.monotonic() - t0
    if not features:
        raise RuntimeError('No covered source locations in requested server source tree')
    (output / 'features.json').write_text(json.dumps(sorted(features)))
    (output / 'summary.json').write_text(json.dumps(
        {'covered_features': len(features), 'totals': totals,
         'source_root': source_root, 'profiles': [str(p) for p in profiles],
         'timings_seconds': t}, indent=2))
    return {'features': features, 'totals': totals, 'timings': t}


def source_features_from_profdata(binary, profdata, tools, output, source_root):
    """Same as source_features but skips merging; profdata must already exist."""
    output.mkdir(parents=True, exist_ok=True)
    t = {}
    trace = output / 'coverage.lcov'
    t0 = time.monotonic()
    with trace.open('wb') as f:
        subprocess.run([str(tools / 'llvm-cov'), 'export', str(binary),
                        '-format=lcov', '-instr-profile=' + str(profdata),
                        '-ignore-filename-regex=(/src/third_party/|/external/)'],
                       check=True, stdout=f, timeout=180)
    t['export'] = time.monotonic() - t0
    t0 = time.monotonic()
    features = set()
    totals = {'lines': 0, 'branches': 0}
    filename = None
    source_root = str(Path(source_root).resolve()) + '/'
    mongo_tree = source_root.endswith('/src/mongo/')
    with trace.open() as f:
        for line in f:
            if line.startswith('SF:'):
                path = line[3:].strip()
                filename = path[len(source_root):] if path.startswith(source_root) else None
                if filename is None and mongo_tree:
                    normalized = '/' + path
                    marker = '/src/mongo/'
                    if marker in normalized:
                        filename = ('generated/' if path.startswith('bazel-out/') else '') + \
                                   normalized.split(marker, 1)[1]
            elif filename and line.startswith('DA:'):
                row, count, *_ = line[3:].strip().split(',')
                totals['lines'] += 1
                if int(count) > 0:
                    features.add(f'L:{filename}:{row}')
            elif filename and line.startswith('BRDA:'):
                row, block, branch, count = line[5:].strip().split(',')
                totals['branches'] += 1
                if count != '-' and int(count) > 0:
                    features.add(f'B:{filename}:{row}:{block}:{branch}')
    t['parse'] = time.monotonic() - t0
    if not features:
        raise RuntimeError('No covered source locations in requested server source tree')
    (output / 'features.json').write_text(json.dumps(sorted(features)))
    (output / 'summary.json').write_text(json.dumps(
        {'covered_features': len(features), 'totals': totals,
         'source_root': source_root, 'profdata': str(profdata),
         'timings_seconds': t}, indent=2))
    return {'features': features, 'totals': totals, 'timings': t}
