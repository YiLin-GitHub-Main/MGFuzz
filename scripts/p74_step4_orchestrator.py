#!/usr/bin/env python3
"""P7.4 Step 4a cold-start orchestrator and 19h formal queue.

Each campaign iteration executes exactly one seed on a fresh ha8 cluster.
Feedback policies never receive elapsed/remaining time.  The 19h formal queue
is intentionally only a configuration in Step 4a; it is not started here.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
sys.path.insert(0, str(ROOT / 'scripts'))

import p74_step4a_seedspace as S  # noqa: E402
import p74_step4a_policies as P  # noqa: E402
import p74_step4a_analysis as A  # noqa: E402
import p74_step4a_cold as C  # noqa: E402

FORMAL_QUEUE = [
    {'run_id': 'dual_feedback_rep1_5h', 'policy': 'dual_feedback',
     'rep': 1, 'seed': 7441, 'budget_sec': 18000},
    {'run_id': 'random_rep1_2h', 'policy': 'random',
     'rep': 1, 'seed': 7442, 'budget_sec': 7200},
    {'run_id': 'code_only_rep1_2h', 'policy': 'code_only',
     'rep': 1, 'seed': 7443, 'budget_sec': 7200},
    {'run_id': 'state_only_rep1_2h', 'policy': 'state_only',
     'rep': 1, 'seed': 7444, 'budget_sec': 7200},
    {'run_id': 'dual_feedback_rep2_2h', 'policy': 'dual_feedback',
     'rep': 2, 'seed': 7445, 'budget_sec': 7200},
    {'run_id': 'random_rep2_2h', 'policy': 'random',
     'rep': 2, 'seed': 7446, 'budget_sec': 7200},
    {'run_id': 'code_only_rep2_2h', 'policy': 'code_only',
     'rep': 2, 'seed': 7447, 'budget_sec': 7200},
    {'run_id': 'state_only_rep2_2h', 'policy': 'state_only',
     'rep': 2, 'seed': 7448, 'budget_sec': 7200},
]
TOTAL_FORMAL_SECONDS = sum(x['budget_sec'] for x in FORMAL_QUEUE)


def load_json(p):
    return json.loads(Path(p).read_text())


def write_json(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str))


def read_jsonl(p):
    return A.read_jsonl(p)


def append_jsonl(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, 'a') as f:
        f.write(json.dumps(obj, ensure_ascii=False, default=str) + '\n')
        f.flush()
        try:
            os.fsync(f.fileno())
        except Exception:
            pass


def coverage_branch_union(outroot, seed_id, tag='seed'):
    branches = set()
    counts = {}
    for role in ('config', 'shard0', 'shard1'):
        p = Path(outroot) / 'coverage' / seed_id / tag / role / \
            'B_features.json'
        if p.exists():
            items = load_json(p)
            branches.update(items)
            counts[role] = len(items)
    return branches, counts


def derive_new_ids(spec, result, seen_code, seen_state, code_baseline,
                   state_baseline):
    if not result.get('valid'):
        return {
            'new_code_ids': [], 'new_state_ids': [],
            'new_code_count': 0, 'new_state_count': 0,
            'cumulative_new_code': len(seen_code - code_baseline),
            'cumulative_new_state': len(seen_state - state_baseline),
        }
    branches, per_role = coverage_branch_union(
        result['_outroot'], spec['mutant_id'], result['_tag'])
    protocol_ids = S.protocol_core_branch_ids(branches)
    state_ids = S.canonical_state_ids(
        spec, result.get('event') or {}, result.get('metrics_delta') or {},
        prior=state_baseline)
    new_code = protocol_ids - seen_code
    new_state = state_ids - seen_state
    return {
        'new_code_ids': sorted(new_code),
        'new_state_ids': sorted(new_state),
        'new_code_count': len(new_code),
        'new_state_count': len(new_state),
        'cumulative_new_code': len(
            (seen_code | new_code) - code_baseline),
        'cumulative_new_state': len(
            (seen_state | new_state) - state_baseline),
        'protocol_core_count_this_seed': len(protocol_ids),
        'canonical_state_count_this_seed': len(state_ids),
        'B_counts_by_role': per_role,
    }


def run_campaign(policy, seed, budget_sec, output, run_id=None,
                 rep=None, max_iters=None, shadow_enabled=None,
                 initial_seeds=None):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    events_path = output / 'events.jsonl'
    metadata_path = output / 'run_metadata.json'
    if events_path.exists():
        raise SystemExit(
            f'refusing to append to an existing campaign: {events_path}')
    code_baseline = S.initial_code_baseline()
    state_baseline = S.initial_state_baseline()
    scheduler = P.Step4Scheduler(
        policy, seed, initial_seeds=initial_seeds)
    seen_code = set(code_baseline)
    seen_state = set(state_baseline)
    events = []
    anomalies = []
    if shadow_enabled is None:
        shadow_enabled = max_iters is None
    run_id = run_id or f'{policy}_seed{seed}'
    started_epoch = time.time()
    t0 = time.monotonic()
    metadata = {
        'phase': 'P7.4 Step 4a cold-start campaign',
        'run_id': run_id,
        'policy': policy,
        'rep': rep,
        'seed': seed,
        'budget_sec': budget_sec,
        'max_iters': max_iters,
        'started_at': started_epoch,
        'initial_seed_pool': S.describe_space(),
        'cold_start': True,
        'cluster_reused': False,
        'warm_reuse': False,
        'batch_flush': False,
        'primary_normalization_enabled': False,
        'horizon_agnostic_scheduler': True,
        'shadow_enabled': bool(shadow_enabled),
        'events_path': str(events_path),
    }
    write_json(metadata_path, metadata)
    write_json(output / 'shadow_early_stop.json',
               {'enabled': bool(shadow_enabled),
                'triggered': False,
                'reason': 'not_evaluated'})
    stopped_reason = 'completed'
    completed = 0
    try:
        while True:
            elapsed = time.monotonic() - t0
            if max_iters is not None and completed >= int(max_iters):
                stopped_reason = 'max_iters'
                break
            if elapsed >= float(budget_sec):
                stopped_reason = 'budget_reached'
                break
            action = scheduler.choose()
            spec = action['candidate']
            t_start = time.monotonic() - t0
            result, _reused = C.run_one_cold(
                spec, output, phase='P7.4 Step 4a cold campaign seed',
                tag='seed', reuse_existing=False)
            result['_outroot'] = str(output)
            result['_tag'] = 'seed'
            t_end = time.monotonic() - t0
            valid = bool(result.get('valid'))
            feedback = derive_new_ids(
                spec, result, seen_code, seen_state, code_baseline,
                state_baseline)
            if valid:
                seen_code |= set(feedback['new_code_ids'])
                seen_state |= set(feedback['new_state_ids'])
            else:
                anomalies.append({
                    'iter_idx': action['iter_idx'],
                    'seed_id': action['seed_id'],
                    'reasons': result.get('valid_reasons') or ['invalid'],
                })
            event = {
                'iter_idx': action['iter_idx'],
                'run_id': run_id,
                'policy': policy,
                'parent_seed_id': action['parent_seed_id'],
                'mutation_operator': action['mutation_operator'],
                'seed_id': action['seed_id'],
                'mutant_id': spec.get('mutant_id'),
                't_start_sec': round(t_start, 3),
                't_end_sec': round(t_end, 3),
                'duration_sec': round(t_end - t_start, 3),
                'valid': valid,
                'oracle_ok': bool(result.get('oracle_all_ok')),
                'anomalies': [] if valid else (
                    result.get('valid_reasons') or ['invalid']),
                'new_strict_protocol_core_branches':
                    feedback['new_code_count'],
                'cumulative_new_strict_protocol_core_branches':
                    feedback['cumulative_new_code'],
                'new_canonical_2pc_states':
                    feedback['new_state_count'],
                'cumulative_new_canonical_2pc_states':
                    feedback['cumulative_new_state'],
                'new_strict_protocol_core_branch_ids':
                    feedback['new_code_ids'],
                'new_canonical_2pc_state_ids':
                    feedback['new_state_ids'],
                'cold_start': True,
                'cluster_reused': False,
                'target54_parallel_export': bool(
                    (result.get('coverage_export') or {}).get(
                        'parallel_roles')),
                'profiles_deleted': (
                    result.get('profiles_deleted', 0)
                    + result.get('coverage_profiles_deleted', 0)),
                'topology_removed': result.get('topology_removed'),
                'start_seconds': result.get('start_seconds'),
                'setup_seconds': result.get('setup_seconds'),
                'scenario_seconds': result.get('scenario_seconds'),
                'coverage_seconds': result.get('coverage_seconds'),
                'cleanup_seconds': result.get('cleanup_seconds'),
                'total_seconds': result.get('total_seconds'),
                'server_capture_error_count':
                    result.get('server_capture_error_count'),
                'protocol_core_count_this_seed':
                    feedback.get('protocol_core_count_this_seed'),
                'canonical_state_count_this_seed':
                    feedback.get('canonical_state_count_this_seed'),
                'event_path': str(
                    output / 'runs' / spec['mutant_id'] / 'seed' /
                    'event.json'),
            }
            append_jsonl(events_path, event)
            events.append(event)
            scheduler.observe(
                action, feedback['new_code_count'],
                feedback['new_state_count'], valid)
            completed += 1
            if shadow_enabled:
                shadow = A.shadow_early_stop(
                    events, min(time.monotonic() - t0, float(budget_sec)))
                write_json(output / 'shadow_early_stop.json', shadow)
            print(json.dumps({
                'iter_idx': action['iter_idx'],
                'policy': policy,
                'parent_seed_id': action['parent_seed_id'],
                'mutation_operator': action['mutation_operator'],
                'seed_id': action['seed_id'],
                'valid': valid,
                'new_code': feedback['new_code_count'],
                'new_state': feedback['new_state_count'],
                'duration_sec': round(t_end - t_start, 3),
                't_end_sec': round(t_end, 3),
            }, ensure_ascii=False), flush=True)
    except KeyboardInterrupt:
        stopped_reason = 'interrupted'
    except Exception as e:  # noqa: BLE001
        stopped_reason = 'fatal_error'
        anomalies.append({
            'iter_idx': completed + 1,
            'fatal_error': type(e).__name__ + ': ' + str(e),
        })
    elapsed = time.monotonic() - t0
    if stopped_reason == 'fatal_error':
        metadata['fatal_error'] = anomalies[-1].get('fatal_error')
    if shadow_enabled:
        shadow = A.shadow_early_stop(
            events, min(elapsed, float(budget_sec)))
    else:
        shadow = {
            'enabled': False,
            'triggered': False,
            'reason': 'max_iters' if max_iters is not None else 'disabled',
        }
    write_json(output / 'shadow_early_stop.json', shadow)
    metadata.update({
        'stopped_reason': stopped_reason,
        'elapsed_sec': round(elapsed, 3),
        'completed_iters': completed,
        'event_count': len(events),
        'valid_event_count': sum(1 for e in events if e.get('valid')),
        'anomaly_count': len(anomalies),
        'anomalies': anomalies,
        'cumulative_new_strict_protocol_core_branches':
            len(seen_code - code_baseline),
        'cumulative_new_canonical_2pc_states':
            len(seen_state - state_baseline),
        'scheduler': scheduler.describe(),
        'shadow_early_stop': shadow,
        'completed_at': time.time(),
        'aborted': stopped_reason in ('fatal_error', 'interrupted'),
    })
    write_json(metadata_path, metadata)
    return metadata


def write_formal_queue(path=None):
    path = Path(path) if path else (ROOT / 'config/formal_queue_19h.json')
    config = {
        'phase': 'MGFuzz P7.4 Step 4 formal queue (8 runs, 19h)',
        'total_budget_seconds': TOTAL_FORMAL_SECONDS,
        'total_budget_hours': TOTAL_FORMAL_SECONDS / 3600.0,
        'sequence': FORMAL_QUEUE,
        'one_click_command': (
            'python3 scripts/p74_step4_orchestrator.py '
            '--queue config/formal_queue_19h.json '
            '--output runs/p74_step4_main'),
        'started': False,
    }
    write_json(path, config)
    return config


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--policy', choices=P.POLICIES, default=None)
    ap.add_argument('--seed', type=int, default=None)
    ap.add_argument('--budget-sec', type=float, default=None)
    ap.add_argument('--max-iters', type=int, default=None)
    ap.add_argument('--output', type=Path, default=None)
    ap.add_argument('--run-id', default=None)
    ap.add_argument('--rep', type=int, default=None)
    ap.add_argument('--queue', type=Path, default=None)
    ap.add_argument('--write-queue', type=Path, default=None)
    ap.add_argument('--validate-queue', type=Path, default=None,
                    help='parse a queue JSON, validate its fields, and exit')
    args = ap.parse_args()
    if args.validate_queue:
        queue = load_json(args.validate_queue)
        runs = queue.get('sequence') if isinstance(queue, dict) else queue
        if not isinstance(runs, list):
            raise SystemExit('queue has no sequence list')
        required = {'run_id', 'policy', 'seed', 'budget_sec'}
        for i, run in enumerate(runs):
            missing = required - set(run)
            if missing:
                raise SystemExit(
                    f'queue run {i} missing fields: {sorted(missing)}')
            if run['policy'] not in P.POLICIES:
                raise SystemExit(
                    f"queue run {i} has unknown policy {run['policy']!r}")
        total = sum(run['budget_sec'] for run in runs)
        declared = queue.get('total_budget_seconds') if isinstance(
            queue, dict) else None
        if declared is not None and declared != total:
            raise SystemExit(
                f'queue total_budget_seconds={declared} != sum={total}')
        print(json.dumps({
            'queue': str(args.validate_queue),
            'run_count': len(runs),
            'run_ids': [run['run_id'] for run in runs],
            'total_budget_seconds': total,
            'total_budget_hours': total / 3600.0,
            'started': queue.get('started') if isinstance(queue, dict) else None,
        }, indent=2, ensure_ascii=False))
        return
    if args.write_queue:
        config = write_formal_queue(args.write_queue)
        print(json.dumps(config, indent=2, ensure_ascii=False))
        return
    if args.queue:
        if args.output is None:
            raise SystemExit('--output is required with --queue')
        queue = load_json(args.queue)
        runs = queue.get('sequence') if isinstance(queue, dict) else queue
        outroot = args.output
        for run in runs:
            print('START_CAMPAIGN', run['run_id'], flush=True)
            run_campaign(
                run['policy'], run['seed'], run['budget_sec'],
                outroot / run['run_id'], run_id=run['run_id'],
                rep=run.get('rep'), max_iters=run.get('max_iters'))
        print('FORMAL_QUEUE_COMPLETE', flush=True)
        return
    if args.output is None:
        raise SystemExit('--output is required')
    if args.policy is None or args.seed is None or args.budget_sec is None:
        raise SystemExit('--policy, --seed and --budget-sec are required '
                         'unless --queue/--write-queue is used')
    metadata = run_campaign(
        args.policy, args.seed, args.budget_sec, args.output,
        run_id=args.run_id, rep=args.rep, max_iters=args.max_iters)
    print(json.dumps(metadata, indent=2, ensure_ascii=False, default=str))


if __name__ == '__main__':
    main()
