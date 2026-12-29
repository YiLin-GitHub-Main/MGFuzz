#!/usr/bin/env python3
"""P7.4 Step 3b per-round coverage collection.

Step 3 exported each role sequentially.  Step 3b keeps the same per-round
target54 profile and per-role compact segments, but runs the three independent
role exports concurrently.  ``p73_coverage.export_lcov`` already passes the 54
target source paths to llvm-cov; this module makes that explicit in the
recorded summary and adds an optional raw-profile copy for the one-off export
equivalence probe.
"""
from __future__ import annotations

import json
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import p73_coverage as C
import p74_step3_warm as W

COVERAGE_ROLES = ('config', 'shard0', 'shard1')


def _binary_for(cluster, role):
    if role == 'config':
        return cluster.config_rs.mongod
    if role == 'shard0':
        return cluster.shard0_rs.mongod
    if role == 'shard1':
        return cluster.shard1_rs.mongod
    raise ValueError('unknown role ' + str(role))


def _collect_one_role(role, binary, files, cov_dir):
    cov_dir = Path(cov_dir)
    cov_dir.mkdir(parents=True, exist_ok=True)
    summary = C.collect_role(
        role, binary, [str(p) for p in files], cov_dir, full_equiv=False)
    summary['step3b_targeted_export'] = True
    summary['step3b_target_file_count'] = len(C.target_files())
    summary['step3b_role_parallel'] = True
    (cov_dir / 'summary.json').write_text(
        json.dumps(summary, indent=2, ensure_ascii=False, default=str))
    return summary


def collect_round_coverage_parallel(cluster, outroot, mutant_id, tag,
                                    save_raw_to=None, workers=3):
    """Collect one round's coverage with the three roles in parallel."""
    t0 = time.monotonic()
    dump = W.coverage_dump_all(cluster)
    files_by_role, files_by_node = W.gather_profraws(cluster)
    raw = {role: W._raw_metrics(files)
           for role, files in files_by_role.items()}
    saved = {}
    if save_raw_to is not None:
        save_root = Path(save_raw_to)
        for role in COVERAGE_ROLES:
            role_files = [Path(p) for p in (files_by_role.get(role) or [])]
            if not role_files:
                continue
            dst_role = save_root / role
            dst_role.mkdir(parents=True, exist_ok=True)
            copied = []
            for src in role_files:
                dst = dst_role / src.name
                shutil.copy2(src, dst)
                copied.append(str(dst))
            saved[role] = {
                'role': role,
                'binary': str(_binary_for(cluster, role)),
                'source_files': [str(p) for p in role_files],
                'saved_files': copied,
                'bytes': sum(Path(p).stat().st_size for p in copied),
            }
        if saved:
            save_root.mkdir(parents=True, exist_ok=True)
            (save_root / 'raw_manifest.json').write_text(
                json.dumps({
                    'phase': 'P7.4 Step 3b raw-profile preservation probe',
                    'base_commit': 'b02fb348cd78beb17f6cd8bfe04a6cd26edc1948',
                    'mutant_id': mutant_id,
                    'tag': tag,
                    'raw': saved,
                }, indent=2, ensure_ascii=False, default=str))

    coverage = {}
    errors = []
    compact_bytes = 0
    role_timings = {}
    tasks = {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for role in COVERAGE_ROLES:
            files = files_by_role.get(role) or []
            cov_dir = Path(outroot) / 'coverage' / mutant_id / tag / role
            if not files:
                summary = {
                    'role': role, 'error': 'no profraws',
                    'profraw_count': 0, 'B_count': None,
                    'step3b_targeted_export': True,
                    'step3b_target_file_count': len(C.target_files()),
                    'step3b_role_parallel': True,
                }
                cov_dir.mkdir(parents=True, exist_ok=True)
                (cov_dir / 'summary.json').write_text(
                    json.dumps(summary, indent=2, ensure_ascii=False))
                coverage[role] = summary
                errors.append(f'{role}:no_profraws')
                continue
            tasks[role] = pool.submit(
                _collect_one_role, role, _binary_for(cluster, role), files,
                cov_dir)
        for role, future in tasks.items():
            try:
                summary = future.result()
                coverage[role] = summary
                if summary.get('error') or summary.get('B_count') is None:
                    errors.append(
                        f"{role}:{summary.get('error') or 'no_B_count'}")
                role_timings[role] = {
                    'merge_seconds': summary.get('merge_seconds'),
                    'filtered_export_seconds':
                        summary.get('filtered_export_seconds'),
                    'merge_wall_seconds': summary.get('merge_wall_seconds'),
                    'B_count': summary.get('B_count'),
                }
            except Exception as e:  # noqa: BLE001
                err = type(e).__name__ + ': ' + str(e)
                errors.append(f'{role}:{err}')
                coverage[role] = {
                    'role': role, 'error': err,
                    'profraw_count': len(files_by_role.get(role) or []),
                    'B_count': None,
                }
            compact_bytes += W._compact_bytes(
                Path(outroot) / 'coverage' / mutant_id / tag / role)
    cleanup = W.cleanup_live_profraws(cluster)
    return {
        'dump': dump,
        'dump_ok': all(x.get('ok') for x in dump),
        'files_by_node': files_by_node,
        'raw': raw,
        'raw_bytes': sum(v['bytes'] for v in raw.values()),
        'coverage': coverage,
        'compact_bytes': compact_bytes,
        'errors': errors,
        'cleanup': cleanup,
        'raw_saved_to': str(save_raw_to) if save_raw_to is not None else None,
        'coverage_export': {
            'targeted_export': True,
            'target_file_count': len(C.target_files()),
            'target_files': C.target_files(),
            'parallel_roles': True,
            'workers': workers,
            'role_timings': role_timings,
        },
        'seconds': round(time.monotonic() - t0, 3),
    }
