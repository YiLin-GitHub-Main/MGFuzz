#!/usr/bin/env python3
"""P7.4 Step 4a pure cold-start seed executor.

Every seed execution starts its own fresh ha8 cluster.  The runner integrates
the Step 3b activation-relative failpoint wait and the target54 parallel
llvm-cov export, keeps per-seed coverage attribution, and removes raw
profiles/intermediate coverage and the temporary topology before returning.
"""
from __future__ import annotations

import json
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
sys.path.insert(0, str(ROOT / 'scripts'))

from p73_sharded import ShardedCluster  # noqa: E402
from p73_step1_scenarios import (coordinator_doc_counts, sum_two_pc,  # noqa: E402
                                 two_pc_metrics_by_shard)
import p74_step3b_scenarios as F  # noqa: E402
from p74_step3b_warm import collect_round_coverage_parallel  # noqa: E402
from p74_step2b_run import (compute_valid, copy_logs,  # noqa: E402
                            max_coord_docs)


def load_json(p):
    return json.loads(Path(p).read_text())


def write_json(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str))


def cleanup_profiles(base):
    """Delete any residual raw/intermediate coverage files under a path."""
    base = Path(base)
    if not base.exists():
        return 0
    n = 0
    for p in base.rglob('*'):
        if p.is_file() and p.name.endswith(('.profraw', '.profdata', '.lcov')):
            try:
                p.unlink()
                n += 1
            except Exception:
                pass
    return n


def capture_error_count(event):
    """Count direct server-observation capture errors in an operator event."""
    n = 0
    for obs in event.get('protocol_observations') or []:
        n += len((obs.get('server_observation') or {}).get(
            'capture_errors') or [])
    return n


def run_one_cold(spec, outroot, phase='P7.4 Step 4a cold seed', tag='run',
                 reuse_existing=False):
    """Run one seed on a fresh ha8 cluster and cleanup before returning."""
    outroot = Path(outroot)
    mutant_id = spec['mutant_id']
    run_dir = outroot / 'runs' / mutant_id / tag
    base = outroot / 'topologies' / mutant_id / tag
    cov_dir = outroot / 'coverage' / mutant_id / tag
    event_path = run_dir / 'event.json'
    if reuse_existing and event_path.exists():
        return load_json(event_path), True
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    if cov_dir.exists():
        shutil.rmtree(cov_dir, ignore_errors=True)
    run_dir.mkdir(parents=True, exist_ok=True)
    t_all = time.monotonic()
    cluster = ShardedCluster(base, topology='ha8', cache_gb=0.25)
    result = {
        'phase': phase,
        'tag': tag,
        'mutant_id': mutant_id,
        'title': spec.get('title'),
        'pattern': spec.get('pattern'),
        'concurrency': spec.get('concurrency'),
        'recipe': (spec.get('fault_plan') or {}).get('recipe'),
        'topology': 'ha8',
        'processes': 8,
        'cold_start': True,
        'cluster_reused': False,
        'warm_reuse': False,
        'batch_flush': False,
        'primary_normalization_enabled': False,
        'coverage_roles': ['config', 'shard0', 'shard1'],
        'mongos_coverage_excluded': True,
        'rng_seed': spec.get('rng_seed'),
        'source': spec.get('step4_source') or spec.get('source'),
        'parent_seed_id': spec.get('parent_seed_id'),
        'mutation_operator': spec.get('mutation_operator'),
    }
    valid = False
    reasons = []
    try:
        t0 = time.monotonic()
        cluster.start()
        result['start_seconds'] = round(time.monotonic() - t0, 3)
        pids = {
            'config': [p.pid for p in cluster.config_rs.procs.values()],
            'shard0': [p.pid for p in cluster.shard0_rs.procs.values()],
            'shard1': [p.pid for p in cluster.shard1_rs.procs.values()],
            'mongos': [cluster.mongos.proc.pid],
        }
        t_setup = time.monotonic()
        cluster.add_shards()
        cluster.setup_sharded_accounts()
        result['setup_seconds'] = round(time.monotonic() - t_setup, 3)
        result['metrics_before_by_shard'] = two_pc_metrics_by_shard(cluster)
        result['metrics_before'] = {}
        for by_port in result['metrics_before_by_shard'].values():
            result['metrics_before'].update(by_port)
        result['coordinator_docs_before'] = coordinator_doc_counts(cluster)
        t_scn = time.monotonic()
        event = F.run_operator_fixed(
            spec, cluster, flush_router=False, aux_retry_sync=False,
            aux_update_order=False, stepdown_release_delay=None,
            aux_block_before_stepdown=False)
        result['scenario_seconds'] = round(time.monotonic() - t_scn, 3)
        result['event'] = event
        result['metrics_after_by_shard'] = two_pc_metrics_by_shard(cluster)
        result['metrics_after'] = {}
        for by_port in result['metrics_after_by_shard'].values():
            result['metrics_after'].update(by_port)
        result['coordinator_docs_after'] = coordinator_doc_counts(cluster)
        result['metrics_before_sum'] = sum_two_pc(result['metrics_before'])
        result['metrics_after_sum'] = sum_two_pc(result['metrics_after'])
        result['metrics_delta'] = {
            k: result['metrics_after_sum'][k] - result['metrics_before_sum'][k]
            for k in result['metrics_after_sum']}
        result['metrics_delta_by_shard'] = {
            shard: {
                k: sum_two_pc(result['metrics_after_by_shard'][shard]).get(k, 0)
                - sum_two_pc(result['metrics_before_by_shard'][shard]).get(k, 0)
                for k in sum_two_pc(result['metrics_after_by_shard'][shard])}
            for shard in ('shard0', 'shard1')}
        result['coordinator_docs_after_max'] = max_coord_docs(
            result['coordinator_docs_after'])
        result['oracle_all_ok'] = event.get('oracle', {}).get('all_ok')
        result['final_ok'] = event.get('oracle', {}).get('final_ok')
        result['failpoint_hit'] = all(
            (fp.get('wait') or {}).get('ok')
            for fp in event.get('failpoints') or [])
        result['server_capture_error_count'] = capture_error_count(event)
        result['server_side_observation_enabled'] = event.get(
            'server_side_observation_enabled')
        t_cov = time.monotonic()
        coverage = collect_round_coverage_parallel(
            cluster, outroot, mutant_id, tag)
        result['coverage_seconds'] = round(time.monotonic() - t_cov, 3)
        result['coverage'] = coverage['coverage']
        result['coverage_export'] = coverage['coverage_export']
        result['coverage_cleanup'] = coverage.get('cleanup')
        result['coverage_errors'] = coverage['errors']
        result['B_counts_by_role'] = {
            role: cov.get('B_count') for role, cov in coverage['coverage'].items()}
        bsets = []
        for role in ('config', 'shard0', 'shard1'):
            bp = cov_dir / role / 'B_features.json'
            if bp.exists():
                bsets.append(set(load_json(bp)))
        result['B_cluster_count'] = len(set().union(*bsets)) if bsets else None
        result['coverage_compact_bytes'] = coverage.get('compact_bytes')
        t_stop = time.monotonic()
        profraws = cluster.stop()
        result['stop_seconds'] = round(time.monotonic() - t_stop, 3)
        result['profraw_counts_at_stop'] = {
            k: len(v) for k, v in profraws.items()}
        result['residual_processes'] = [
            {'pid': pid, 'role': role} for role, plist in pids.items()
            for pid in plist if Path(f'/proc/{pid}').exists()]
        valid, reasons = compute_valid(
            spec, event, result['coverage'], result['metrics_delta'],
            result['coordinator_docs_after_max'], result['residual_processes'])
        if result['server_capture_error_count'] != 0:
            reasons.append('server_capture_errors')
        if event.get('server_side_observation_enabled') is not True:
            reasons.append('server_side_observation_missing')
        result['valid'] = bool(valid and not reasons)
        result['valid_reasons'] = reasons
    except Exception as e:  # noqa: BLE001
        result['error'] = type(e).__name__ + ': ' + str(e)
        result['valid'] = False
        result['valid_reasons'] = ['harness_exception']
        try:
            cluster.stop()
        except Exception as e2:  # noqa: BLE001
            result['stop_error'] = type(e2).__name__ + ': ' + str(e2)
    # Always archive/cleanup before returning.  Raw profiles and the temporary
    # topology directory are never kept for the long-running campaign.
    t_clean = time.monotonic()
    if not result.get('valid') and base.exists():
        adir = outroot / 'anomalies' / f'{tag}_{mutant_id}'
        adir.mkdir(parents=True, exist_ok=True)
        result['anomaly_dir'] = str(adir)
        try:
            result['copied_logs'] = copy_logs(base, adir)
        except Exception as e:  # noqa: BLE001
            result['copy_logs_error'] = type(e).__name__ + ': ' + str(e)
    result['profiles_deleted'] = cleanup_profiles(base)
    # Also remove any stray raw/intermediate files under the per-seed coverage
    # directory if a collector failed to clean them.
    result['coverage_profiles_deleted'] = cleanup_profiles(cov_dir)
    try:
        shutil.rmtree(base, ignore_errors=True)
    except Exception as e:  # noqa: BLE001
        result['topology_remove_error'] = type(e).__name__ + ': ' + str(e)
    result['cleanup_seconds'] = round(time.monotonic() - t_clean, 3)
    # Remove now-empty per-seed topology parent directories as well.
    for parent in (base.parent, base.parent.parent):
        try:
            if parent.exists() and not any(parent.iterdir()):
                parent.rmdir()
        except Exception:
            pass
    result['topology_removed'] = not base.exists()
    result['total_seconds'] = round(time.monotonic() - t_all, 3)
    write_json(event_path, result)
    return result, False
