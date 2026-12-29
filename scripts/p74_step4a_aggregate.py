#!/usr/bin/env python3
"""P7.4 Step 4a aggregation and matplotlib plotting from events.jsonl.

Outputs the four-group 2h ablation table (rep1, rep2, mean, min-max; n=2, no
p-values), the 5h main trajectory, Step 5 shadow-early-stop analysis, and
high-resolution PNG/SVG figures.  AUC is a step function over t_end_sec <=
budget_sec; an aborted trial is never extended to the horizon.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
sys.path.insert(0, str(ROOT / 'scripts'))

import p74_step4a_analysis as A  # noqa: E402

POLICIES = ('random', 'code_only', 'state_only', 'dual_feedback')
POLICY_LABEL = {
    'random': 'Random',
    'code_only': 'Code-only',
    'state_only': 'State-only',
    'dual_feedback': 'Dual feedback',
}


def load(p):
    return json.loads(Path(p).read_text())


def write(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str))


def discover_runs(root):
    root = Path(root)
    runs = []
    if (root / 'events.jsonl').exists():
        runs.append(root)
    else:
        for child in sorted(root.iterdir() if root.exists() else []):
            if child.is_dir() and (child / 'events.jsonl').exists():
                runs.append(child)
    return runs


def load_run(run_dir):
    run_dir = Path(run_dir)
    metadata = (load(run_dir / 'run_metadata.json')
                if (run_dir / 'run_metadata.json').exists() else {})
    events = A.read_jsonl(run_dir / 'events.jsonl')
    events.sort(key=lambda e: (e.get('t_end_sec', 0),
                               e.get('iter_idx', 0)))
    return {
        'run_dir': str(run_dir),
        'metadata': metadata,
        'events': events,
        'policy': metadata.get('policy') or (
            events[0].get('policy') if events else None),
        'rep': metadata.get('rep'),
        'seed': metadata.get('seed'),
        'budget_sec': metadata.get('budget_sec'),
        'run_id': metadata.get('run_id') or run_dir.name,
        'aborted': bool(metadata.get('aborted')),
        'shadow': metadata.get('shadow_early_stop'),
    }


def run_metrics(run, budget_sec=None, aborted=None):
    events = run['events']
    budget = float(budget_sec if budget_sec is not None
                   else (run.get('budget_sec') or 0))
    aborted = bool(run.get('aborted')) if aborted is None else aborted
    usable = [e for e in events
              if float(e.get('t_end_sec', 0)) <= budget]
    code_auc = A.stepwise_auc(
        [{'t_end_sec': e.get('t_end_sec'),
          'new_count': e.get('new_strict_protocol_core_branches', 0),
          'iter_idx': e.get('iter_idx')} for e in events],
        budget, aborted=aborted)
    state_auc = A.stepwise_auc(
        [{'t_end_sec': e.get('t_end_sec'),
          'new_count': e.get('new_canonical_2pc_states', 0),
          'iter_idx': e.get('iter_idx')} for e in events],
        budget, aborted=aborted)
    last = usable[-1] if usable else {}
    return {
        'budget_sec': budget,
        'aborted': aborted,
        'final_new_strict_protocol_core_branches': int(
            last.get('cumulative_new_strict_protocol_core_branches', 0) or 0),
        'final_new_canonical_2pc_states': int(
            last.get('cumulative_new_canonical_2pc_states', 0) or 0),
        'code_auc_seconds': code_auc,
        'state_auc_seconds': state_auc,
        'iterations_within_budget': len(usable),
        'last_event_sec': last.get('t_end_sec'),
        'anomaly_count': int(run['metadata'].get('anomaly_count', 0) or 0),
        'note': ('no final-level extension for aborted trials' if aborted
                 else 'step function integrated to budget; events with '
                      't_end_sec > budget excluded'),
    }


def mean_min_max(values):
    vals = [v for v in values if v is not None]
    if not vals:
        return {'n': 0, 'mean': None, 'min': None, 'max': None}
    return {
        'n': len(vals),
        'mean': sum(vals) / len(vals),
        'min': min(vals),
        'max': max(vals),
    }


def build_ablation_2h(runs):
    # Formal rep mapping.  For dual_feedback rep1 the 5h main run's [0,7200]
    # prefix is the horizon-agnostic 2h value.
    candidates = {}
    for run in runs:
        policy = run.get('policy')
        if policy not in POLICIES:
            continue
        candidates.setdefault(policy, []).append(run)
    groups = {}
    rows = []
    for policy in POLICIES:
        reps = {}
        for wanted_rep in (1, 2):
            chosen = None
            source = None
            for run in candidates.get(policy, []):
                if run.get('rep') != wanted_rep:
                    continue
                if run.get('budget_sec') == 7200:
                    chosen, source = run, '2h_run'
                    break
                if policy == 'dual_feedback' and run.get(
                        'budget_sec', 0) >= 18000:
                    chosen, source = run, '5h_prefix_truncated_at_7200'
                    break
            if chosen is None:
                reps[f'rep{wanted_rep}'] = None
                continue
            metrics = run_metrics(chosen, budget_sec=7200)
            reps[f'rep{wanted_rep}'] = {
                'run_id': chosen['run_id'],
                'seed': chosen.get('seed'),
                'source_budget_sec': chosen.get('budget_sec'),
                'source': source,
                **metrics,
            }
        metric_keys = (
            'final_new_strict_protocol_core_branches',
            'final_new_canonical_2pc_states',
            'code_auc_seconds', 'state_auc_seconds')
        summary = {}
        for key in metric_keys:
            vals = [((reps.get(f'rep{r}') or {}).get(key))
                    for r in (1, 2)]
            if key in ('code_auc_seconds', 'state_auc_seconds'):
                vals = [((reps.get(f'rep{r}') or {}).get(key) or {}).get(
                    'auc') for r in (1, 2)]
            summary[key] = mean_min_max(vals)
        groups[policy] = {
            'label': POLICY_LABEL[policy],
            'rep1': reps.get('rep1'),
            'rep2': reps.get('rep2'),
            'mean': {k: summary[k]['mean'] for k in metric_keys},
            'min': {k: summary[k]['min'] for k in metric_keys},
            'max': {k: summary[k]['max'] for k in metric_keys},
            'n': max(summary[k]['n'] for k in metric_keys),
            'complete': all(reps.get(f'rep{r}') is not None
                            for r in (1, 2)),
            'no_p_value': True,
        }
        for rep_name in ('rep1', 'rep2'):
            rep = reps.get(rep_name)
            if rep is None:
                continue
            row = {
                'policy': policy,
                'row_type': rep_name,
                'source_run_id': rep['run_id'],
                'source_budget_sec': rep['source_budget_sec'],
                'final_new_strict_protocol_core_branches':
                    rep['final_new_strict_protocol_core_branches'],
                'final_new_canonical_2pc_states':
                    rep['final_new_canonical_2pc_states'],
                'code_auc_seconds': rep['code_auc_seconds']['auc'],
                'state_auc_seconds': rep['state_auc_seconds']['auc'],
                'n_reps': groups[policy]['n'],
                'complete': groups[policy]['complete'],
                'no_p_value': True,
            }
            rows.append(row)
        for row_type in ('mean', 'min', 'max'):
            row = {
                'policy': policy,
                'row_type': row_type,
                'source_run_id': '',
                'source_budget_sec': 7200,
                'final_new_strict_protocol_core_branches':
                    groups[policy][row_type][
                        'final_new_strict_protocol_core_branches'],
                'final_new_canonical_2pc_states':
                    groups[policy][row_type]['final_new_canonical_2pc_states'],
                'code_auc_seconds': groups[policy][row_type][
                    'code_auc_seconds'],
                'state_auc_seconds': groups[policy][row_type][
                    'state_auc_seconds'],
                'n_reps': groups[policy]['n'],
                'complete': groups[policy]['complete'],
                'no_p_value': True,
            }
            rows.append(row)
    return {
        'phase': 'P7.4 Step 4a 2h ablation table',
        'budget_sec': 7200,
        'n_per_group': 2,
        'p_values': None,
        'p_value_note': ('n=2; no significance test is emitted; table lists '
                         'rep1, rep2, mean and min-max only'),
        'auc_rule': ('stepwise cumulative-new integral with '
                     't_end_sec <= budget_sec; aborted trials are truncated '
                     'at their last event and never extended to the horizon'),
        'dual_feedback_rep1_source': (
            'dual_feedback rep1 5h run prefix [0,7200] by horizon-agnostic '
            'scheduling; no independent 2h dual rep1 run is scheduled'),
        'groups': groups,
        'missing_note': ('groups with n<2 are incomplete; the dry-run only '
                         'contains a single dual_feedback dry-run campaign'),
    }


def build_5h(runs):
    candidates = [
        r for r in runs
        if r.get('policy') == 'dual_feedback'
        and (r.get('budget_sec') or 0) >= 18000]
    run = candidates[0] if candidates else None
    if run is None:
        return {
            'available': False,
            'note': ('no 5h dual_feedback run in this input; Step 4a dry-run '
                     'does not start the formal 5h/main experiment'),
            'shadow': None,
            'trajectory': [],
        }
    metrics = run_metrics(run)
    trajectory = [{
        'iter_idx': e.get('iter_idx'),
        't_start_sec': e.get('t_start_sec'),
        't_end_sec': e.get('t_end_sec'),
        'duration_sec': e.get('duration_sec'),
        'new_strict_protocol_core_branches':
            e.get('new_strict_protocol_core_branches'),
        'cumulative_new_strict_protocol_core_branches':
            e.get('cumulative_new_strict_protocol_core_branches'),
        'new_canonical_2pc_states': e.get('new_canonical_2pc_states'),
        'cumulative_new_canonical_2pc_states':
            e.get('cumulative_new_canonical_2pc_states'),
        'valid': e.get('valid'),
    } for e in run['events']]
    return {
        'available': True,
        'run_id': run['run_id'],
        'seed': run.get('seed'),
        'budget_sec': run['budget_sec'],
        'metrics': metrics,
        'shadow': run.get('shadow'),
        'trajectory': trajectory,
    }


def build_shadow_analysis(runs):
    out = []
    for run in runs:
        shadow = run.get('shadow')
        out.append({
            'run_id': run['run_id'],
            'policy': run.get('policy'),
            'rep': run.get('rep'),
            'budget_sec': run.get('budget_sec'),
            'shadow_early_stop': shadow,
        })
    return {
        'phase': 'P7.4 Step 5 shadow early-stop analysis (passive)',
        'rule': ('first occurrence of three consecutive 30-minute windows '
                 'with zero new strict protocol-core branches and zero new '
                 'canonical 2PC states; anomaly windows are excluded from '
                 'saturation; the recorder never stops the run'),
        'runs': out,
    }


def _save(fig, outdir, name):
    outdir.mkdir(parents=True, exist_ok=True)
    fig.savefig(outdir / f'{name}.png', dpi=300, bbox_inches='tight')
    fig.savefig(outdir / f'{name}.svg', bbox_inches='tight')
    plt.close(fig)


def plot_trajectories(runs, outdir, name='trajectories', title=None,
                      horizon_sec=None, min_budget_sec=None):
    """Plot cumulative increments, never beyond a campaign's horizon.

    A 2h view truncates the 5h main campaign at 7200s (its horizon-agnostic
    prefix), and a 5h view truncates at 18000s.  A horizon point is added only
    as a flat plotting endpoint so the line reaches the evaluation horizon;
    no event with t_end_sec beyond that horizon is ever read.
    """
    fig, axes = plt.subplots(2, 1, figsize=(10, 7), sharex=True)
    plotted = False
    for run in runs:
        run_budget = float(run.get('budget_sec') or 0)
        if min_budget_sec is not None and run_budget < float(min_budget_sec):
            continue
        limit = run_budget
        if horizon_sec is not None:
            limit = min(limit, float(horizon_sec))
        events = [e for e in run['events']
                  if float(e.get('t_end_sec', 0)) <= limit]
        if not events:
            continue
        label = f"{run['policy']} rep={run.get('rep')} {run['run_id']}"
        if horizon_sec is not None and run_budget > limit:
            label += f" [0,{int(limit)}s prefix]"
        xs = [0.0] + [float(e.get('t_end_sec', 0)) for e in events]
        code = [0] + [int(e.get('cumulative_new_strict_protocol_core_branches',
                             0) or 0) for e in events]
        state = [0] + [int(e.get('cumulative_new_canonical_2pc_states',
                              0) or 0) for e in events]
        if limit > 0 and xs[-1] < limit:
            xs.append(limit)
            code.append(code[-1])
            state.append(state[-1])
        axes[0].step(xs, code, where='post', label=label)
        axes[1].step(xs, state, where='post', label=label)
        plotted = True
    if not plotted:
        axes[0].text(0.5, 0.5, 'No campaigns in this horizon',
                     ha='center', va='center')
    axes[0].set_ylabel('new strict 2PC protocol-core branches')
    axes[1].set_ylabel('new canonical 2PC states')
    axes[1].set_xlabel('campaign elapsed seconds')
    for ax in axes:
        ax.grid(alpha=0.3)
        if plotted:
            ax.legend(fontsize=7)
    fig.suptitle(title or (
        'P7.4 Step 4 cold-start trajectories (per-campaign budget)'))
    _save(fig, outdir, name)


def plot_ablation_2h(ablation, outdir):
    fig, axes = plt.subplots(2, 1, figsize=(9, 7))
    policies = list(POLICIES)
    labels = [POLICY_LABEL[p] for p in policies]
    for ax, key, title in (
            (axes[0], 'code_auc_seconds',
             '2h ablation: strict 2PC code AUC'),
            (axes[1], 'state_auc_seconds',
             '2h ablation: canonical 2PC state AUC')):
        means = []
        for p in policies:
            val = (ablation['groups'].get(p, {}).get('mean') or {}).get(key)
            if val is None:
                val = (ablation['groups'].get(p, {}).get('mean') or {}).get(
                    'code_auc_seconds' if key == 'code_auc_seconds'
                    else 'state_auc_seconds')
            # mean dict fields are separate; seek flat keys.
            if val is None:
                val = 0.0
            means.append(val)
        ax.bar(range(len(policies)), means)
        ax.set_xticks(range(len(policies)))
        ax.set_xticklabels(labels, rotation=15)
        ax.set_title(title)
        ax.set_ylabel('AUC (branch·s or state·s)')
        ax.grid(axis='y', alpha=0.3)
        ax.text(0.02, 0.95, 'n=2 per group; no p-value tests',
                transform=ax.transAxes, fontsize=8, va='top')
    fig.suptitle('Step 4a 2h ablation (rep1/rep2, mean, min-max in JSON/CSV)')
    _save(fig, outdir, 'ablation_2h')


def plot_shadow(shadow_analysis, outdir):
    runs = shadow_analysis.get('runs') or []
    fig, ax = plt.subplots(figsize=(10, 5))
    plotted = False
    for run in runs:
        shadow = run.get('shadow_early_stop') or {}
        windows = shadow.get('windows') or []
        if not windows:
            continue
        plotted = True
        xs = [w['window_index'] for w in windows]
        code = [w['new_strict_protocol_core_branches'] for w in windows]
        state = [w['new_canonical_2pc_states'] for w in windows]
        label = run.get('run_id')
        ax.plot(xs, code, marker='o', label=f'{label} code')
        ax.plot(xs, state, marker='s', label=f'{label} state')
        for w in windows:
            if w.get('anomaly_window'):
                ax.axvspan(w['window_index'] - 0.5, w['window_index'] + 0.5,
                           color='red', alpha=0.12)
    if not plotted:
        ax.text(0.5, 0.5, 'No completed shadow windows in this input',
                ha='center', va='center')
    ax.set_xlabel('30-minute window index')
    ax.set_ylabel('new increments in window')
    ax.set_title('Step 5 shadow early-stop windows (passive; no interruption)')
    ax.grid(alpha=0.3)
    if plotted:
        ax.legend(fontsize=7)
    _save(fig, outdir, 'shadow_early_stop')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--runs-root', type=Path, required=True)
    ap.add_argument('--output', type=Path, required=True)
    args = ap.parse_args()
    out = args.output
    out.mkdir(parents=True, exist_ok=True)
    run_dirs = discover_runs(args.runs_root)
    runs = [load_run(r) for r in run_dirs]
    ablation = build_ablation_2h(runs)
    main5 = build_5h(runs)
    shadow = build_shadow_analysis(runs)
    all_runs = []
    for run in runs:
        all_runs.append({
            'run_id': run['run_id'],
            'policy': run.get('policy'),
            'rep': run.get('rep'),
            'seed': run.get('seed'),
            'budget_sec': run.get('budget_sec'),
            'event_count': len(run['events']),
            'metrics': run_metrics(run),
        })
    write(out / 'ablation_2h.json', ablation)
    with open(out / 'ablation_2h.csv', 'w', newline='') as f:
        cols = [
            'policy', 'row_type', 'source_run_id', 'source_budget_sec',
            'final_new_strict_protocol_core_branches',
            'final_new_canonical_2pc_states', 'code_auc_seconds',
            'state_auc_seconds', 'n_reps', 'complete', 'no_p_value']
        writer = csv.DictWriter(f, fieldnames=cols)
        writer.writeheader()
        for policy, group in ablation['groups'].items():
            for rep in ('rep1', 'rep2'):
                item = group.get(rep)
                if not item:
                    continue
                writer.writerow({
                    'policy': policy, 'row_type': rep,
                    'source_run_id': item['run_id'],
                    'source_budget_sec': item['source_budget_sec'],
                    'final_new_strict_protocol_core_branches':
                        item['final_new_strict_protocol_core_branches'],
                    'final_new_canonical_2pc_states':
                        item['final_new_canonical_2pc_states'],
                    'code_auc_seconds': item['code_auc_seconds']['auc'],
                    'state_auc_seconds': item['state_auc_seconds']['auc'],
                    'n_reps': group['n'], 'complete': group['complete'],
                    'no_p_value': True,
                })
            for row_type in ('mean', 'min', 'max'):
                writer.writerow({
                    'policy': policy, 'row_type': row_type,
                    'source_run_id': '', 'source_budget_sec': 7200,
                    'final_new_strict_protocol_core_branches':
                        group[row_type][
                            'final_new_strict_protocol_core_branches'],
                    'final_new_canonical_2pc_states':
                        group[row_type]['final_new_canonical_2pc_states'],
                    'code_auc_seconds':
                        group[row_type]['code_auc_seconds'],
                    'state_auc_seconds':
                        group[row_type]['state_auc_seconds'],
                    'n_reps': group['n'], 'complete': group['complete'],
                    'no_p_value': True,
                })
    write(out / 'main_5h_trajectory.json', main5)
    with open(out / 'main_5h_trajectory.csv', 'w', newline='') as f:
        cols = ['iter_idx', 't_start_sec', 't_end_sec', 'duration_sec',
                'new_strict_protocol_core_branches',
                'cumulative_new_strict_protocol_core_branches',
                'new_canonical_2pc_states',
                'cumulative_new_canonical_2pc_states', 'valid']
        writer = csv.DictWriter(f, fieldnames=cols)
        writer.writeheader()
        for row in main5.get('trajectory') or []:
            writer.writerow({k: row.get(k) for k in cols})
    write(out / 'shadow_early_stop_analysis.json', shadow)
    write(out / 'all_runs.json', {'runs': all_runs})
    write(out / 'aggregate_summary.json', {
        'phase': 'P7.4 Step 4a aggregate',
        'input_root': str(args.runs_root),
        'run_count': len(runs),
        'ablation_2h_complete_groups': sum(
            1 for g in ablation['groups'].values() if g['complete']),
        'n_per_group': 2,
        'p_values': None,
        'p_value_note': 'n=2; no p-value tests emitted',
        'auc_rule': ablation['auc_rule'],
        'main_5h_available': main5['available'],
        'shadow_available_windows': sum(
            len((r.get('shadow_early_stop') or {}).get('windows') or [])
            for r in shadow['runs']),
        'plots': ['trajectories.png', 'trajectories.svg',
                  'trajectories_2h.png', 'trajectories_2h.svg',
                  'trajectories_5h.png', 'trajectories_5h.svg',
                  'ablation_2h.png', 'ablation_2h.svg',
                  'shadow_early_stop.png', 'shadow_early_stop.svg'],
    })
    plots = out / 'plots'
    plot_trajectories(
        runs, plots,
        title='P7.4 Step 4 cold-start trajectories '
              '(per-campaign budget; no post-budget events)')
    plot_trajectories(
        runs, plots, name='trajectories_2h', horizon_sec=7200,
        title='P7.4 Step 4 2h trajectories '
              '(t_end_sec <= 7200; dual rep1 is 5h prefix)')
    plot_trajectories(
        runs, plots, name='trajectories_5h', horizon_sec=18000,
        min_budget_sec=18000,
        title='P7.4 Step 4 5h main trajectory (t_end_sec <= 18000)')
    plot_ablation_2h(ablation, plots)
    plot_shadow(shadow, plots)
    print(json.dumps({
        'output': str(out),
        'runs': len(runs),
        'ablation_complete_groups': sum(
            1 for g in ablation['groups'].values() if g['complete']),
        'main_5h_available': main5['available'],
        'plots': sorted(str(p) for p in plots.glob('*')),
    }, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
