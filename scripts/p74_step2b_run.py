#!/usr/bin/env python3
"""P7.4 Step 2b cold-start runner (Y-only, formal or isolated preflight).

Every formal operator round is a fresh 8-process ha8 cluster.  Failed attempts
are kept in the denominator and archived under anomalies/; nothing is silently
replaced.  Preflight runs use a separate output root and are never part of the
formal denominator.
"""
from __future__ import annotations

import argparse
import json
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
sys.path.insert(0, str(ROOT / 'scripts'))

from p73_sharded import ShardedCluster  # noqa: E402
import p73_coverage  # noqa: E402
from p73_step1_scenarios import (coordinator_doc_counts, sum_two_pc,  # noqa: E402
                                 two_pc_metrics_by_shard)
from p74_step2b_scenarios import run_operator  # noqa: E402
from p73_step0_benchmark import ResourceMonitor  # noqa: E402

ORACLE_NAMES = ('O1', 'O4', 'O5', 'O_ref_model', 'O_history',
                'cross_shard_snapshot_observer', 'O_non_tx_local')
CORE_CLASSES = ('coordinator_core', 'participant_core')


def load_json(p):
    return json.loads(Path(p).read_text())


def max_coord_docs(counts):
    vals = []
    if isinstance(counts, dict):
        for shard in ('shard0', 'shard1'):
            for v in (counts.get(shard) or {}).values():
                if isinstance(v, int):
                    vals.append(v)
        if isinstance(counts.get('config_primary'), int):
            vals.append(counts['config_primary'])
    return max(vals) if vals else None


def copy_logs(base, dest):
    base = Path(base); dest = Path(dest)
    copied = []
    if not base.exists():
        return copied
    for p in base.glob('**/logs/*'):
        if p.is_file():
            target = dest / p.relative_to(base)
            target.parent.mkdir(parents=True, exist_ok=True)
            try:
                shutil.copy2(p, target)
                copied.append(str(target))
            except Exception:
                pass
    return copied


def cleanup_profiles(base):
    base = Path(base)
    if not base.exists():
        return 0
    n = 0
    for p in base.rglob('*'):
        if p.is_file() and p.name.endswith(('.profraw', '.profdata', '.lcov')):
            try:
                p.unlink(); n += 1
            except Exception:
                pass
    return n


def _failpoint_ok(event):
    failpoints = event.get('failpoints') or []
    if not failpoints:
        return False, ['no_failpoints_recorded']
    reasons = []
    for fp in failpoints:
        if not (fp.get('configure') or {}).get('ok'):
            reasons.append(f"failpoint_{fp.get('name')}_configure_failed")
        if not (fp.get('wait') or {}).get('ok'):
            reasons.append(f"failpoint_{fp.get('name')}_not_hit")
        if not (fp.get('disable') or {}).get('ok'):
            reasons.append(f"failpoint_{fp.get('name')}_disable_failed")
    stepdowns = event.get('stepdowns') or []
    for st in stepdowns:
        if not st.get('ok'):
            reasons.append(f"stepdown_{st.get('shard')}_failed")
        if not st.get('new_primary'):
            reasons.append(f"stepdown_{st.get('shard')}_no_new_primary")
    return (not reasons), reasons


def compute_valid(spec, event, coverage, metrics_delta,
                  coordinator_docs_after_max, residual_processes):
    reasons = []
    if event.get('error'):
        reasons.append('harness_error: ' + str(event['error']))
    if not event.get('oracle'):
        reasons.append('missing_oracle')
    else:
        if not event['oracle'].get('all_ok'):
            reasons.append('oracle_all_ok_false')
        if not event['oracle'].get('final_ok'):
            reasons.append('final_not_expected')
        for name in ORACLE_NAMES:
            item = (event['oracle'].get('oracles') or {}).get(name)
            if not (item or {}).get('ok'):
                reasons.append(f'oracle_{name}_false')
    if coordinator_docs_after_max != 0:
        reasons.append(f'coordinator_docs_after={coordinator_docs_after_max}')
    if residual_processes:
        reasons.append('residual_processes')
    for role, cov in (coverage or {}).items():
        if not isinstance(cov, dict) or cov.get('error') or cov.get('B_count') is None:
            reasons.append(f'coverage_{role}_error')
    if event.get('job_level_error'):
        reasons.append(event['job_level_error'])
    if not event.get('target_outcome_matches_manifest'):
        reasons.append('target_outcome_mismatch')
    if event.get('observed_target_outcome') not in ('committed', 'aborted'):
        reasons.append('target_outcome_unresolved')
    for aux in event.get('auxiliary') or []:
        if aux.get('outcome') not in ('committed', 'aborted'):
            reasons.append(f"aux_{aux.get('txn_id')}_outcome_unresolved")
        if aux.get('thread_alive'):
            reasons.append(f"aux_{aux.get('txn_id')}_thread_alive")
        if aux.get('error'):
            reasons.append(f"aux_{aux.get('txn_id')}_error")
    if not (event.get('coordinator_docs_clear') or {}).get('ok'):
        reasons.append('coordinator_documents_not_cleared')
    fp_ok, fp_reasons = _failpoint_ok(event)
    if not fp_ok:
        reasons.extend(fp_reasons)
    target = spec['transactions'][0]
    if target.get('kind') == 'cross_shard':
        if (metrics_delta or {}).get('totalStartedTwoPhaseCommit', 0) < 1:
            reasons.append('two_phase_started_lt_1')
        if spec.get('target_outcome') == 'committed':
            if (metrics_delta or {}).get('totalCommittedTwoPhaseCommit', 0) < 1:
                reasons.append('two_phase_committed_lt_1')
        elif spec.get('target_outcome') == 'aborted':
            if (metrics_delta or {}).get('totalAbortedTwoPhaseCommit', 0) < 1:
                reasons.append('two_phase_aborted_lt_1')
    if not event.get('server_side_observation_enabled'):
        reasons.append('server_side_observation_missing')
    observations = event.get('protocol_observations') or []
    if not observations:
        reasons.append('no_protocol_observations')
    for obs in observations:
        if not obs.get('server_observation'):
            reasons.append('observation_missing_server_snapshot')
        if not obs.get('server_target_summary'):
            reasons.append('observation_missing_target_summary')
    return (not reasons), reasons


def run_one(spec, outroot, phase, tag, reuse_existing=True, preflight=False,
            control=False):
    mutant_id = spec['mutant_id']
    run_dir = outroot / 'runs' / mutant_id / tag
    base = outroot / 'topologies' / mutant_id / tag
    cov_glob = outroot / 'coverage' / mutant_id / tag
    event_path = run_dir / 'event.json'
    if reuse_existing and event_path.exists():
        return load_json(event_path), True
    run_dir.mkdir(parents=True, exist_ok=True)
    if base.exists():
        shutil.rmtree(base, ignore_errors=True)
    cluster = ShardedCluster(base, topology='ha8', cache_gb=0.25)
    t0 = time.monotonic()
    result = {
        'phase': ('P7.4 Step 2b preflight' if preflight else
                  'P7.4 Step 2b same-observer control' if control else
                  'P7.4 Step 2b operator expansion'),
        'phase_tag': phase, 'tag': tag, 'preflight': bool(preflight),
        'control': bool(control),
        'mutant_id': mutant_id, 'title': spec['title'],
        'pattern': spec['pattern'], 'concurrency': spec['concurrency'],
        'recipe': spec['fault_plan']['recipe'],
        'topology': 'ha8', 'processes': 8,
        'coverage_roles': ['config', 'shard0', 'shard1'],
        'mongos_coverage_excluded': True,
        'rng_seed': spec.get('rng_seed'),
        'run_index': spec.get('slot'),
    }
    monitor = None
    valid = False
    reasons = []
    try:
        cluster.start()
        result['start_seconds'] = round(time.monotonic() - t0, 3)
        pids = {
            'config': [p.pid for p in cluster.config_rs.procs.values()],
            'shard0': [p.pid for p in cluster.shard0_rs.procs.values()],
            'shard1': [p.pid for p in cluster.shard1_rs.procs.values()],
            'mongos': [cluster.mongos.proc.pid],
        }
        monitor = ResourceMonitor(pids, base)
        monitor.start()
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
        event = run_operator(spec, cluster)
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
        if monitor is not None:
            monitor.stop()
            result['peak_rss_bytes_by_role'] = monitor.peak_rss
            result['peak_rss_bytes_total'] = monitor.peak_rss_total
            result['peak_disk_bytes'] = monitor.peak_disk
            result['monitor_samples'] = monitor.samples
        t_stop = time.monotonic()
        profraws = cluster.stop()
        result['stop_seconds'] = round(time.monotonic() - t_stop, 3)
        result['profraw_counts'] = {k: len(v) for k, v in profraws.items()}
        result['residual_processes'] = [
            {'pid': pid, 'role': role} for role, plist in pids.items()
            for pid in plist if Path(f'/proc/{pid}').exists()]
        coverage = {}
        for role in ('config', 'shard0', 'shard1'):
            cov_dir = cov_glob / role
            binary = (cluster.config_rs.mongod if role == 'config'
                      else cluster.shard0_rs.mongod if role == 'shard0'
                      else cluster.shard1_rs.mongod)
            coverage[role] = p73_coverage.collect_role(
                role, binary, profraws.get(role, []), cov_dir, full_equiv=False)
        result['coverage'] = coverage
        result['B_counts_by_role'] = {
            role: cov.get('B_count') for role, cov in coverage.items()}
        bsets = []
        for role, cov in coverage.items():
            bp = cov_glob / role / 'B_features.json'
            if bp.exists():
                bsets.append(set(load_json(bp)))
        result['B_cluster_count'] = len(set().union(*bsets)) if bsets else None
        result['total_seconds'] = round(time.monotonic() - t0, 3)
        valid, reasons = compute_valid(
            spec, event, coverage, result['metrics_delta'],
            result['coordinator_docs_after_max'], result['residual_processes'])
        result['valid'] = valid
        result['valid_reasons'] = reasons
    except Exception as e:  # noqa: BLE001
        result['error'] = type(e).__name__ + ': ' + str(e)
        result['valid'] = False
        result['valid_reasons'] = ['harness_exception']
        try:
            if monitor is not None:
                monitor.stop()
        except Exception:
            pass
        try:
            cluster.stop()
        except Exception as e2:  # noqa: BLE001
            result['stop_error'] = type(e2).__name__ + ': ' + str(e2)
        result['total_seconds'] = round(time.monotonic() - t0, 3)
    if result.get('valid'):
        try:
            cleanup_profiles(base)
            shutil.rmtree(base, ignore_errors=True)
            result['topology_removed'] = True
        except Exception:
            result['topology_removed'] = False
    else:
        adir = outroot / 'anomalies' / f'{phase}_{mutant_id}_{tag}'
        adir.mkdir(parents=True, exist_ok=True)
        result['anomaly_dir'] = str(adir)
        result['copied_logs'] = copy_logs(base, adir)
        cleanup_profiles(base)
        try:
            if base.exists():
                shutil.move(str(base), str(adir / 'topology'))
                result['topology_archive'] = str(adir / 'topology')
            result['topology_removed'] = False
        except Exception as e:  # noqa: BLE001
            result['topology_archive_error'] = type(e).__name__ + ': ' + str(e)
            result['topology_removed'] = False
    event_path.write_text(json.dumps(result, indent=2, default=str))
    return result, False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--phase', choices=['initial', 'repro'], default='initial')
    ap.add_argument('--repro-index', type=int, choices=[1, 2], default=1)
    ap.add_argument('--output', type=Path, default=ROOT / 'runs/p74_step2b')
    ap.add_argument('--manifest', type=Path, default=None)
    ap.add_argument('--ids', default='')
    ap.add_argument('--preflight', action='store_true')
    ap.add_argument('--control', action='store_true')
    ap.add_argument('--reuse-existing', action='store_true', default=True)
    args = ap.parse_args()
    out = args.output
    out.mkdir(parents=True, exist_ok=True)
    (out / 'anomalies').mkdir(parents=True, exist_ok=True)
    manifest_path = args.manifest or (out / 'operator_manifest.json')
    manifest = load_json(manifest_path)
    specs = {m['mutant_id']: m for m in manifest['mutants']}
    selected = ([x.strip() for x in args.ids.split(',') if x.strip()]
                or manifest['run_order'])
    tag = 'initial' if args.phase == 'initial' else f'repro_{args.repro_index}'
    progress_path = out / (
        f'progress_{args.phase}' + ('' if args.phase == 'initial'
                                    else f'_{args.repro_index}') + '.json')
    results = []
    for mutant_id in selected:
        spec = specs.get(mutant_id)
        if spec is None:
            raise SystemExit('unknown mutant ' + mutant_id)
        print('START_RUN', args.phase, tag, mutant_id, flush=True)
        result, reused = run_one(
            spec, out, args.phase, tag, reuse_existing=args.reuse_existing,
            preflight=args.preflight, control=args.control)
        results.append(result)
        progress_path.write_text(json.dumps(results, indent=2, default=str))
        print(json.dumps({
            'phase': args.phase, 'tag': tag, 'mutant_id': mutant_id,
            'recipe': spec['fault_plan']['recipe'],
            'valid': result.get('valid'), 'reused': reused,
            'reasons': result.get('valid_reasons'),
            'total_seconds': result.get('total_seconds'),
            'metrics_delta': result.get('metrics_delta'),
            'metrics_delta_by_shard': result.get('metrics_delta_by_shard'),
        }, ensure_ascii=False, default=str), flush=True)
    anomalies = []
    for p in sorted((out / 'runs').glob(f'*/{tag}/event.json')):
        e = load_json(p)
        if not e.get('valid'):
            anomalies.append({
                'phase': args.phase, 'tag': tag,
                'mutant_id': e.get('mutant_id'),
                'reasons': e.get('valid_reasons'), 'event_path': str(p),
                'anomaly_dir': e.get('anomaly_dir'),
                'preflight': e.get('preflight'),
                'control': e.get('control'),
            })
    (out / (f'anomaly_progress_{args.phase}' + (
        '' if args.phase == 'initial' else f'_{args.repro_index}') + '.json')
     ).write_text(json.dumps({
         'phase': args.phase, 'tag': tag, 'preflight': bool(args.preflight),
         'count': len(anomalies), 'anomalies': anomalies}, indent=2,
         default=str))
    print(json.dumps({
        'phase': args.phase, 'tag': tag,
        'selected_runs': len(selected),
        'anomalies': len(anomalies)}, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
