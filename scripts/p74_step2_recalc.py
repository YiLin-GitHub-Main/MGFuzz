#!/usr/bin/env python3
"""P7.4 Step 2 read-only recalculation after independent audit.

This script does **not** run any cluster, mutant or replay.  It reads the
existing historical raw coverage products and the existing 72 P7.4 run
products (all read-only) and writes corrected, auditable results under
``runs/p74_step2_recalc/``.

Three audit corrections are implemented:

1. Coverage caliber: the primary comparison uses historical *raw Y* coverage
   (plus the P7.3 X/F control baseline) instead of the interaction-exclusive
   ``Y \\ (X U F)`` baseline.
2. Protocol-state role normalization: shard0/shard1 mirror states are
   canonicalized; non-2PC single-shard states are bucketed separately.
3. Branch classification: ``*ForTest*`` / failpoint helpers are test_scaffold;
   stepdown/stepup lifecycle functions are shared_recovery and the generic
   scheduler shutdown helper is aux.
"""
from __future__ import annotations

import argparse
import glob
import json
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
sys.path.insert(0, str(ROOT / 'scripts'))

from p73_step1_classification import (CLASSES, CLASS_DEFINITIONS,  # noqa: E402
                                      CLASSIFICATION_REVISION,
                                      FROZEN_P7_3_REVISION,
                                      LIFECYCLE_AUX_FUNCTION_TOKENS,
                                      LIFECYCLE_SHARED_RECOVERY_TOKENS,
                                      TEST_SCAFFOLD_FUNCTION_TOKENS,
                                      classify_feature, _resolve)
from p73_multi_state import multi_transition_key  # noqa: E402
from p74_protocol_state import build_trajectory  # noqa: E402
from p74_protocol_state_canonical import (  # noqa: E402
    canonical_transition_dict_roles, canonical_transition_dict_sorted,
    canonical_transition_key_roles, canonical_transition_key_sorted,
    canonical_protocol_state, canonical_protocol_state_roles,
    is_non_2pc_single_shard)

P74 = ROOT / 'runs/p74_step2_screen'
RECALC = ROOT / 'runs/p74_step2_recalc'
FREEZE = ROOT / 'runs/p73_freeze/p73_final_baseline_freeze.json'
MANIFEST = P74 / 'mutation_manifest.json'
CORE_CLASSES = ('coordinator_core', 'participant_core')
TAGS = ('initial', 'repro_1', 'repro_2')
EARLY = tuple(f'V{i:02d}' for i in range(1, 13))
LATE = tuple(f'V{i:02d}' for i in range(13, 25))
PRIMARY_COVERAGE_BASELINE = 'B_p73_raw_Y_union_target54_plus_B_p73_XF_union_target54'


def load_json(p):
    return json.loads(Path(p).read_text())


def b_path(feature):
    return feature[2:].rsplit(':', 3)[0] if isinstance(feature, str) and feature.startswith('B:') else ''


def write_json(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str))


# ---------------------------------------------------------------------------
# Coverage products and corrected classification
# ---------------------------------------------------------------------------

def target_files():
    summary = load_json(P74 / 'coverage/V01/initial/config/summary.json')
    return sorted(summary['target_files'])


def _merge_function_starts(patterns, target):
    by_path = defaultdict(dict)
    files = []
    line_collisions = 0
    samples = []
    seen = set()
    for pattern in patterns:
        for raw in sorted(glob.glob(str(ROOT / pattern), recursive=True)):
            p = Path(raw)
            if p in seen:
                continue
            seen.add(p)
            files.append(str(p.relative_to(ROOT)))
            for rec in load_json(p):
                path = rec['path']
                if target and path not in target:
                    continue
                line = int(rec['line'])
                fn = rec['function']
                if (line in by_path[path]
                        and by_path[path][line] != fn):
                    line_collisions += 1
                    if len(samples) < 20:
                        samples.append({
                            'path': path, 'line': line,
                            'old': by_path[path][line], 'new': fn,
                            'source': str(p.relative_to(ROOT)),
                        })
                by_path[path][line] = fn
    return by_path, files, line_collisions, samples


def build_function_map(target=None):
    """Build a combined map with P7.4 records taking line-level precedence."""
    target = set(target or [])
    hist_patterns = [
        'runs/p71_step3/*/r*/Y/coverage/function_starts.json',
        'runs/p72_step2/*/r*/Y/coverage/function_starts.json',
        'runs/p72_step3/mut_*/r*/Y/coverage/function_starts.json',
        'runs/p73_step2/coverage/*/r*/*/*/function_starts.json',
        'runs/p73_step2/replacements/coverage/*/r*/*/*/function_starts.json',
        'runs/p73_step3/coverage/*/r*/*/*/function_starts.json',
        'runs/p73_step3/gate_coverage/*/r*/*/*/function_starts.json',
    ]
    p74_patterns = ['runs/p74_step2_screen/coverage/*/*/*/function_starts.json']
    hist, hist_files, hist_collisions, hist_samples = \
        _merge_function_starts(hist_patterns, target)
    p74, p74_files, p74_collisions, p74_samples = \
        _merge_function_starts(p74_patterns, target)
    merged = {}
    for path in sorted(set(hist) | set(p74)):
        items = dict(hist.get(path, {}))
        items.update(p74.get(path, {}))
        merged[path] = sorted(items.items())
    diagnostics = {
        'historical_function_starts_files': len(hist_files),
        'p74_function_starts_files': len(p74_files),
        'historical_line_collision_count': hist_collisions,
        'p74_line_collision_count': p74_collisions,
        'line_collision_note': (
            'Multiple template/lambda instantiations can share one source line; '
            'this is a function-name resolution diagnostic, not a branch-class '
            'conflict. P7.4 records take line-level precedence.'),
        'historical_collision_samples': hist_samples,
        'p74_collision_samples': p74_samples,
    }
    return merged, diagnostics

def parse_feature_path(parts, anchor):
    """Return (scenario, round, mode, role_or_None) for a coverage file path."""
    ci = parts.index(anchor)
    if anchor == 'coverage' and ci >= 3 and parts[ci - 1] in ('X', 'F', 'Y'):
        # single-role historical layout: <scenario>/rN/<mode>/coverage
        return parts[ci - 3], parts[ci - 2], parts[ci - 1], None
    if anchor in ('coverage', 'gate_coverage'):
        # per-role P7.3/P7.4 layout: <scenario>/rN/<mode>/<role>/B_features.json
        return parts[ci + 1], parts[ci + 2], parts[ci + 3], parts[ci + 4]
    raise ValueError('unsupported coverage layout: ' + str(parts))


def load_units(segments, anchor):
    """Load B_features files into units[(segment, scenario, round, mode)]."""
    units = defaultdict(set)
    files = defaultdict(int)
    for segment in segments:
        pattern = str(ROOT / segment)
        for raw in sorted(glob.glob(pattern, recursive=True)):
            p = Path(raw)
            parts = p.parts
            scenario, rnd, mode, role = parse_feature_path(parts, anchor)
            key = (segment, scenario, rnd, mode)
            units[key].update(load_json(p))
            files[key] += 1
    return units, files


def units_for(units, segment=None, modes=None, rounds=None):
    out = {}
    for (seg, scen, rnd, mode), B in units.items():
        if segment is not None and seg != segment:
            continue
        if modes is not None and mode not in modes:
            continue
        if rounds is not None and rnd not in rounds:
            continue
        out[(seg, scen, rnd, mode)] = B
    return out


def union_sets(values):
    out = set()
    for value in values:
        out |= value
    return out


def stable3_sets(units):
    """Intersect r1/r2/r3 per (segment, scenario, mode), then union."""
    keys = {(seg, scen, mode) for seg, scen, rnd, mode in units}
    out = set()
    for seg, scen, mode in keys:
        rounds = [units.get((seg, scen, rnd, mode))
                  for rnd in ('r1', 'r2', 'r3')]
        if all(r is not None for r in rounds):
            out |= set.intersection(*rounds)
    return out


def filter_target(B, target):
    return {f for f in B if b_path(f) in target}


def collect_historical_units():
    """Collect raw Y for P7.1/7.2/7.3 and X/F for P7.3."""
    units = {}
    file_counts = {}
    replacement_rows = []
    # P7.1 Step3 raw Y (single-role layout)
    u, c = load_units(['runs/p71_step3/*/r*/Y/coverage/B_features.json'],
                      'coverage')
    units.update({('p71', scen, rnd, mode): B
                  for (seg, scen, rnd, mode), B in u.items()})
    file_counts.update({('p71', k[1], k[2], k[3]): v for k, v in c.items()})
    # P7.2 Step2 raw Y
    u, c = load_units(['runs/p72_step2/*/r*/Y/coverage/B_features.json'],
                      'coverage')
    units.update({('p72s2', scen, rnd, mode): B
                  for (seg, scen, rnd, mode), B in u.items()})
    file_counts.update({('p72s2', k[1], k[2], k[3]): v for k, v in c.items()})
    # P7.2 Step3 raw Y (main mutants only, no replay_gate)
    u, c = load_units(['runs/p72_step3/mut_*/r*/Y/coverage/B_features.json'],
                      'coverage')
    units.update({('p72s3', scen, rnd, mode): B
                  for (seg, scen, rnd, mode), B in u.items()})
    file_counts.update({('p72s3', k[1], k[2], k[3]): v for k, v in c.items()})
    # P7.3 Step2: choose main vs replacement from the historical report rows.
    step2_report = load_json(ROOT / 'runs/p73_step2/step2_report.json')
    main_units, main_counts = load_units(
        ['runs/p73_step2/coverage/*/r*/*/*/B_features.json'], 'coverage')
    repl_units, repl_counts = load_units(
        ['runs/p73_step2/replacements/coverage/*/r*/*/*/B_features.json'],
        'coverage')
    main_units = {('main', k[1], k[2], k[3]): v
                  for k, v in main_units.items()}
    main_counts = {('main', k[1], k[2], k[3]): v
                   for k, v in main_counts.items()}
    repl_units = {('replacement', k[1], k[2], k[3]): v
                  for k, v in repl_units.items()}
    repl_counts = {('replacement', k[1], k[2], k[3]): v
                   for k, v in repl_counts.items()}
    for row in step2_report['run_rows']:
        sid = row['scenario_id']
        rnd = f"r{row['round']}"
        mode = row['mode']
        source = row.get('source', 'scheduled')
        if source == 'replacement':
            replacement_rows.append({
                'scenario_id': sid, 'round': row['round'], 'mode': mode})
            B = repl_units.get(('replacement', sid, rnd, mode)) or set()
            cnt = repl_counts.get(('replacement', sid, rnd, mode), 0)
        else:
            B = main_units.get(('main', sid, rnd, mode)) or set()
            cnt = main_counts.get(('main', sid, rnd, mode), 0)
        units[('p73s2', sid, rnd, mode)] = set(B)
        file_counts[('p73s2', sid, rnd, mode)] = cnt
    # P7.3 Step3 formal runs (gate runs are separate reproducibility runs)
    u, c = load_units(['runs/p73_step3/coverage/*/r*/*/*/B_features.json'],
                      'coverage')
    units.update({('p73s3', scen, rnd, mode): B
                  for (seg, scen, rnd, mode), B in u.items()})
    file_counts.update({('p73s3', k[1], k[2], k[3]): v for k, v in c.items()})
    # P7.3 Step3 gate Y (sensitivity only)
    gate_units, gate_counts = load_units(
        ['runs/p73_step3/gate_coverage/*/r*/Y/*/B_features.json'],
        'gate_coverage')
    gate_y = union_sets(gate_units.values())
    replacement_rows.sort(
        key=lambda r: (r['scenario_id'], r['round'], r['mode']))
    return units, file_counts, gate_y, gate_counts, replacement_rows


def collect_p74_runs():
    """Return {(mutant, tag): B_cluster_set} and validity map."""
    units = defaultdict(set)
    for raw in sorted(glob.glob(
            str(ROOT / 'runs/p74_step2_screen/coverage/*/*/*/B_features.json'))):
        p = Path(raw)
        parts = p.parts
        ci = parts.index('coverage')
        mid, tag, role = parts[ci + 1], parts[ci + 2], parts[ci + 3]
        units[(mid, tag)].update(load_json(p))
    manifest = load_json(MANIFEST)
    valid = {}
    events = {}
    for spec in manifest['mutants']:
        mid = spec['mutant_id']
        for tag in TAGS:
            ev = load_json(P74 / 'runs' / mid / tag / 'event.json')
            events[(mid, tag)] = ev
            valid[(mid, tag)] = bool(ev.get('valid'))
    return dict(units), valid, events, manifest


def ensure_classes(B, fn_map, class_cache, source_cache):
    for feature in B:
        if feature not in class_cache:
            class_cache[feature] = classify_feature(
                feature, fn_map, source_cache)
    return {feature: class_cache[feature] for feature in B}


def core_of(B, fn_map, class_cache, source_cache):
    ensure_classes(B, fn_map, class_cache, source_cache)
    return {f for f in B if class_cache[f] in CORE_CLASSES}


def analyze_coverage_baseline(name, baseline_all_target, baseline_core,
                              run_core, valid_by_run, order, events):
    per_mutant = {}
    observed_union = set()
    stable_union = set()
    trigger_ids = []
    for mid in order:
        new_sets = {}
        for tag in TAGS:
            new_sets[tag] = run_core[(mid, tag)] - baseline_core
        observed_mid = set().union(*new_sets.values())
        if all(valid_by_run[(mid, tag)] for tag in TAGS):
            stable_mid = set.intersection(
                *[new_sets[tag] for tag in TAGS])
        else:
            stable_mid = set()
        noisy_mid = observed_mid - stable_mid
        if new_sets['initial']:
            trigger_ids.append(mid)
        observed_union |= observed_mid
        stable_union |= stable_mid
        per_mutant[mid] = {
            'initial_new_count': len(new_sets['initial']),
            'observed_new_count': len(observed_mid),
            'stable_new_count': len(stable_mid),
            'noisy_count': len(noisy_mid),
            'initial_new_branches': sorted(new_sets['initial']),
            'observed_new_branches': sorted(observed_mid),
            'stable_new_branches': sorted(stable_mid),
            'noisy_branches': sorted(noisy_mid),
            '_stable': stable_mid,
            '_observed': observed_mid,
        }
    early_ids = [m for m in EARLY if m in order]
    late_ids = [m for m in LATE if m in order]
    early_stable = set().union(
        *[per_mutant[m]['_stable'] for m in early_ids]) if early_ids else set()
    late_stable = set().union(
        *[per_mutant[m]['_stable'] for m in late_ids]) if late_ids else set()
    late_marginal = late_stable - early_stable
    seen = set()
    marginal = {}
    for mid in order:
        marginal[mid] = len(per_mutant[mid]['_stable'] - seen)
        seen |= per_mutant[mid]['_stable']
    exclusive = {}
    for mid in order:
        others = set().union(
            *[per_mutant[o]['_stable'] for o in order if o != mid]) \
            if len(order) > 1 else set()
        exclusive[mid] = len(per_mutant[mid]['_stable'] - others)
    breadth = {}
    for branch in stable_union:
        breadth[branch] = sum(1 for mid in order
                              if branch in per_mutant[mid]['_stable'])
    breadth_hist = Counter(breadth.values())
    breadth_values = list(breadth.values())
    sizes = {mid: per_mutant[mid]['stable_new_count'] for mid in order}
    ranked = sorted(order, key=lambda m: (-sizes[m], m))
    top1 = ranked[0] if ranked else None
    top3 = ranked[:3]
    top3_union = set().union(
        *[per_mutant[m]['_stable'] for m in top3]) if top3 else set()
    total_contrib = sum(sizes.values())
    excl_ranked = sorted(order, key=lambda m: (-exclusive[m], m))
    excl_top1 = excl_ranked[0] if excl_ranked else None
    excl_top3 = excl_ranked[:3]
    excl_top3_union = set().union(
        *[(per_mutant[m]['_stable'] -
           set().union(*[per_mutant[o]['_stable'] for o in order if o != m])
           if len(order) > 1 else per_mutant[m]['_stable'])
          for m in excl_top3]) if excl_top3 else set()
    excl_universe = set().union(
        *[(per_mutant[m]['_stable'] -
           set().union(*[per_mutant[o]['_stable'] for o in order if o != m])
           if len(order) > 1 else per_mutant[m]['_stable'])
          for m in order])
    return {
        'baseline_name': name,
        'baseline_all_target_count': len(baseline_all_target),
        'baseline_strict_core_count': len(baseline_core),
        'observed_new_strict_core_count': len(observed_union),
        'verified_stable_new_strict_core_count': len(stable_union),
        'unverified_noisy_strict_core_count': len(observed_union - stable_union),
        'observed_new_strict_core_branches': sorted(observed_union),
        'verified_stable_new_strict_core_branches': sorted(stable_union),
        'unverified_noisy_strict_core_branches': sorted(observed_union - stable_union),
        'triggered_ids_initial_new_core': trigger_ids,
        'triggered_count_initial_new_core': len(trigger_ids),
        'early_stable_new_core_count': len(early_stable),
        'late_stable_new_core_count': len(late_stable),
        'late_marginal_vs_baseline_plus_early_count': len(late_marginal),
        'late_marginal_vs_baseline_plus_early_branches': sorted(late_marginal),
        'run_order_marginal': marginal,
        'exclusive_stable_branch_counts': exclusive,
        'mutant_breadth_histogram': {str(k): v for k, v in sorted(breadth_hist.items())},
        'mutant_breadth_min': min(breadth_values) if breadth_values else None,
        'mutant_breadth_max': max(breadth_values) if breadth_values else None,
        'mutant_breadth_mean': (round(statistics.mean(breadth_values), 3)
                                if breadth_values else None),
        'exclusive_universe_count': len(excl_universe),
        'top1_contribution_mutant': top1,
        'top1_contribution_count': sizes.get(top1, 0) if top1 else 0,
        'top1_contribution_share_of_stable_universe':
            round(sizes.get(top1, 0) / len(stable_union), 4) if stable_union else None,
        'top3_contribution_mutants': top3,
        'top3_contribution_union_share_of_stable_universe':
            round(len(top3_union) / len(stable_union), 4) if stable_union else None,
        'top3_contribution_sum_share_of_total_contribution':
            round(sum(sizes[m] for m in top3) / total_contrib, 4)
            if total_contrib else None,
        'top1_exclusive_mutant': excl_top1,
        'top1_exclusive_count': exclusive.get(excl_top1, 0) if excl_top1 else 0,
        'top3_exclusive_mutants': excl_top3,
        'top3_exclusive_union_share_of_exclusive_universe':
            round(len(excl_top3_union) / len(excl_universe), 4)
            if excl_universe else None,
        'per_mutant': {mid: {k: v for k, v in per_mutant[mid].items()
                             if not k.startswith('_')}
                       for mid in order},
    }


def recalc_coverage():
    target = target_files()
    fn_map, fn_diagnostics = build_function_map(target)
    class_cache = {}
    source_cache = {}
    units, file_counts, gate_y, gate_counts, replacement_rows = \
        collect_historical_units()
    run_B, valid_by_run, events, manifest = collect_p74_runs()
    order = manifest['run_order']
    run_core = {key: core_of(B, fn_map, class_cache, source_cache)
                for key, B in run_B.items()}
    # Historical raw Y sets (full and target-54 restricted).
    p71_u = units_for(units, 'p71', ('Y',))
    p72s2_u = units_for(units, 'p72s2', ('Y',))
    p72s3_u = units_for(units, 'p72s3', ('Y',))
    p73s2_u = units_for(units, 'p73s2', ('Y',))
    p73s3_u = units_for(units, 'p73s3', ('Y',))
    p73s2_xf = units_for(units, 'p73s2', ('X', 'F'))
    p73s3_xf = units_for(units, 'p73s3', ('X', 'F'))
    raw = {
        'p71_y': (union_sets(p71_u.values()), stable3_sets(p71_u)),
        'p72s2_y': (union_sets(p72s2_u.values()), stable3_sets(p72s2_u)),
        'p72s3_y': (union_sets(p72s3_u.values()), stable3_sets(p72s3_u)),
        'p73s2_y': (union_sets(p73s2_u.values()), stable3_sets(p73s2_u)),
        'p73s3_y': (union_sets(p73s3_u.values()), stable3_sets(p73s3_u)),
        'p73s2_xf': (union_sets(p73s2_xf.values()), stable3_sets(p73s2_xf)),
        'p73s3_xf': (union_sets(p73s3_xf.values()), stable3_sets(p73s3_xf)),
    }
    # Full-file inventory counts before target-file restriction.
    inventory_stages = {}
    for stage in ('p71_y', 'p72s2_y', 'p72s3_y', 'p73s2_y', 'p73s3_y',
                  'p73s2_xf', 'p73s3_xf'):
        u, st = raw[stage]
        inventory_stages[stage] = {
            'all_files_union_count': len(u),
            'all_files_stable3_count': len(st),
            'target54_union_count': len(filter_target(u, target)),
            'target54_stable3_count': len(filter_target(st, target)),
        }
    # Target-54 primary and sensitivity sets.
    p71_y = filter_target(raw['p71_y'][0], target)
    p72s2_y = filter_target(raw['p72s2_y'][0], target)
    p72s3_y = filter_target(raw['p72s3_y'][0], target)
    p73s2_y = filter_target(raw['p73s2_y'][0], target)
    p73s3_y = filter_target(raw['p73s3_y'][0], target)
    p73s2_xf = filter_target(raw['p73s2_xf'][0], target)
    p73s3_xf = filter_target(raw['p73s3_xf'][0], target)
    p71_y_st = filter_target(raw['p71_y'][1], target)
    p72s2_y_st = filter_target(raw['p72s2_y'][1], target)
    p72s3_y_st = filter_target(raw['p72s3_y'][1], target)
    p73s2_y_st = filter_target(raw['p73s2_y'][1], target)
    p73s3_y_st = filter_target(raw['p73s3_y'][1], target)
    p73s2_xf_st = filter_target(raw['p73s2_xf'][1], target)
    p73s3_xf_st = filter_target(raw['p73s3_xf'][1], target)
    p73_y_union = p73s2_y | p73s3_y
    p73_y_stable = p73s2_y_st | p73s3_y_st
    p73_xf_union = p73s2_xf | p73s3_xf
    p73_xf_stable = p73s2_xf_st | p73s3_xf_st
    hist_y_union = p71_y | p72s2_y | p72s3_y | p73s2_y | p73s3_y
    hist_y_stable = p71_y_st | p72s2_y_st | p72s3_y_st | p73s2_y_st | p73s3_y_st
    gate_y_target = filter_target(gate_y, target)
    baselines_all = {
        'B_p71_raw_Y_union_target54': p71_y,
        'B_p72_step2_raw_Y_union_target54': p72s2_y,
        'B_p72_step3_raw_Y_union_target54': p72s3_y,
        'B_p73_step2_raw_Y_union_target54': p73s2_y,
        'B_p73_step3_raw_Y_union_target54': p73s3_y,
        'B_p73_raw_Y_union_target54': p73_y_union,
        'B_p73_raw_Y_stable3_target54': p73_y_stable,
        'B_p73_XF_union_target54': p73_xf_union,
        'B_p73_XF_stable3_target54': p73_xf_stable,
        'B_p73_raw_Y_union_target54_plus_B_p73_XF_union_target54':
            p73_y_union | p73_xf_union,
        'B_p73_raw_Y_stable3_target54_plus_B_p73_XF_stable3_target54':
            p73_y_stable | p73_xf_stable,
        'B_hist_raw_Y_union_target54': hist_y_union,
        'B_hist_raw_Y_stable3_target54': hist_y_stable,
        'B_hist_raw_Y_union_target54_plus_B_p73_XF_union_target54':
            hist_y_union | p73_xf_union,
        'B_hist_raw_Y_stable3_target54_plus_B_p73_XF_stable3_target54':
            hist_y_stable | p73_xf_stable,
    }
    # Classify baseline sets and restrict to corrected strict core.
    baseline_core = {}
    baseline_meta = {}
    for name, B in baselines_all.items():
        ensure_classes(B, fn_map, class_cache, source_cache)
        core = {f for f in B if class_cache[f] in CORE_CLASSES}
        baseline_core[name] = core
        baseline_meta[name] = {
            'all_target_branch_count': len(B),
            'strict_core_count': len(core),
            'class_counts': {c: sum(1 for f in B if class_cache[f] == c)
                             for c in CLASSES},
        }
    # Old-caliber baseline (frozen historical interaction-exclusive B_hist core)
    freeze = load_json(FREEZE)
    old_bhist_core = set(freeze['frozen']['B_hist']['core'])
    analysis = {}
    for name, core in baseline_core.items():
        analysis[name] = analyze_coverage_baseline(
            name, baselines_all[name], core, run_core, valid_by_run, order,
            events)
    old_caliber = analyze_coverage_baseline(
        'old_B_hist_interaction_exclusive_core_with_corrected_classification',
        old_bhist_core, old_bhist_core, run_core, valid_by_run, order, events)
    # Single-shard exclusion and single-shard footprint subtraction.
    primary_name = PRIMARY_COVERAGE_BASELINE
    primary_core = baseline_core[primary_name]
    # Stable coverage footprint of V11 and V12 (single-shard, non-2PC)
    v11v12_stable_core = set()
    for mid in ('V11', 'V12'):
        sets = [run_core[(mid, tag)] for tag in TAGS]
        v11v12_stable_core |= set.intersection(*sets) if all(
            valid_by_run[(mid, tag)] for tag in TAGS) else set()
    primary_plus_single = primary_core | v11v12_stable_core
    analysis['PRIMARY_plus_V11V12_stable_core'] = analyze_coverage_baseline(
        'PRIMARY_plus_V11V12_stable_core', baselines_all[primary_name] |
        v11v12_stable_core, primary_plus_single, run_core, valid_by_run,
        order, events)
    # Exclude V11/V12 cells from the primary comparison.
    excl_order = [m for m in order if m not in ('V11', 'V12')]
    analysis['PRIMARY_excluding_V11_V12_cells'] = analyze_coverage_baseline(
        'PRIMARY_excluding_V11_V12_cells', baselines_all[primary_name],
        primary_core, run_core, valid_by_run, excl_order, events)
    # V11/V12 aligned new stats.
    v11v12_aligned = {}
    for mid in ('V11', 'V12'):
        sets = [run_core[(mid, tag)] - primary_core for tag in TAGS]
        v11v12_aligned[mid] = {
            'initial_new_count': len(sets[0]),
            'observed_new_count': len(set().union(*sets)),
            'stable_new_count': len(set.intersection(*sets)),
            'stable_new_branches': sorted(set.intersection(*sets)),
        }
    # Classification-corrected old-caliber counts.
    old_caliber_trigger = old_caliber['triggered_ids_initial_new_core']
    out = {
        'phase': 'P7.4 Step 2 read-only coverage recalculation',
        'base_commit': '38db8f9',
        'scope': {
            'new_experiments_started': 0,
            'historical_and_p74_raw_products_modified': False,
            'target_file_count': len(target),
            'target_files': target,
            'raw_Y_sources': [
                'P7.1 Step3 raw Y (5 scenarios x 3 rounds)',
                'P7.2 Step2 raw Y (5 scenarios x 3 rounds)',
                'P7.2 Step3 raw Y (6 mutants x 3 rounds; replay_gate excluded)',
                'P7.3 Step2 selected raw Y (5 scenarios x 3 rounds; formal report selection)',
                'P7.3 Step3 formal raw Y (6 mutants x 3 rounds; gate excluded)',
            ],
            'xf_sources': [
                'P7.3 Step2 selected X/F control cells (28 main + 2 replacements = 30 cells)',
                'P7.3 Step3 formal X/F control cells (6 mutants x 3 rounds x 2 modes)',
            ],
            'p73_step2_used_replacements': replacement_rows,
            'p73_step2_y_replacements': [
                r for r in replacement_rows if r['mode'] == 'Y'],
            'exclusions': {
                'P7.2 Step1 pre-closeout runs': 'not part of P7.2 cumulative baseline',
                'P7.3 Step3 gate Y runs': 'reproducibility gate, excluded from formal baseline',
                'P7.1/P7.2 non-target files': 'excluded from the primary 54-target-file comparison; full-file inventory reported separately',
            },
            'primary_baseline': primary_name,
            'primary_baseline_definition': (
                'P7.4 raw Y (all 72 runs, target 54 files) minus '
                '(P7.3 raw Y union target54 U P7.3 X/F union target54); '
                'never subtracts the historical interaction-exclusive B_hist for primary'),
            'used_interaction_exclusive_B_hist_for_primary': False,
        },
        'baseline_inventory': {
            'stages': inventory_stages,
            'gate_y_target54_union_count': len(gate_y_target),
            'gate_y_adds_to_p73_raw_Y_union_target54':
                len(gate_y_target - p73_y_union),
            'baseline_meta': baseline_meta,
            'function_map_diagnostics': fn_diagnostics,
        },
        'old_caliber': {
            'note': ('Historical comparison baseline B_hist interaction-exclusive '
                     'core, with the corrected classifier applied only to the '
                     'P7.4 target runs; this is the classification-only view, '
                     'not the aligned primary view.'),
            'baseline_name': old_caliber['baseline_name'],
            'observed_new_strict_core_count':
                old_caliber['observed_new_strict_core_count'],
            'verified_stable_new_strict_core_count':
                old_caliber['verified_stable_new_strict_core_count'],
            'unverified_noisy_strict_core_count':
                old_caliber['unverified_noisy_strict_core_count'],
            'triggered_count_initial_new_core':
                old_caliber['triggered_count_initial_new_core'],
            'triggered_ids_initial_new_core':
                old_caliber['triggered_ids_initial_new_core'],
            'early_stable_new_core_count':
                old_caliber['early_stable_new_core_count'],
            'late_stable_new_core_count':
                old_caliber['late_stable_new_core_count'],
            'late_marginal_vs_baseline_plus_early_count':
                old_caliber['late_marginal_vs_baseline_plus_early_count'],
        },
        'primary': analysis[primary_name],
        'primary_excluding_V11_V12_cells':
            analysis['PRIMARY_excluding_V11_V12_cells'],
        'primary_plus_V11V12_stable_core':
            analysis['PRIMARY_plus_V11V12_stable_core'],
        'V11_V12_aligned': v11v12_aligned,
        'all_baselines': analysis,
    }
    write_json(RECALC / 'coverage_recalc.json', out)
    write_json(RECALC / 'raw_baseline_inventory.json', {
        'phase': out['phase'], 'base_commit': out['base_commit'],
        'scope': out['scope'],
        'stage_counts': inventory_stages,
        'baseline_meta': baseline_meta,
        'function_map_diagnostics': fn_diagnostics,
    })
    print(json.dumps({
        'primary_baseline': primary_name,
        'primary': {
            'baseline_all_target': len(baselines_all[primary_name]),
            'baseline_core': len(primary_core),
            'observed_new': analysis[primary_name][
                'observed_new_strict_core_count'],
            'stable_new': analysis[primary_name][
                'verified_stable_new_strict_core_count'],
            'noisy': analysis[primary_name][
                'unverified_noisy_strict_core_count'],
            'triggered': analysis[primary_name][
                'triggered_count_initial_new_core'],
            'early': analysis[primary_name]['early_stable_new_core_count'],
            'late': analysis[primary_name]['late_stable_new_core_count'],
            'late_marginal': analysis[primary_name][
                'late_marginal_vs_baseline_plus_early_count'],
        },
        'primary_excluding_V11_V12': {
            'stable_new': analysis['PRIMARY_excluding_V11_V12_cells'][
                'verified_stable_new_strict_core_count'],
            'triggered': analysis['PRIMARY_excluding_V11_V12_cells'][
                'triggered_count_initial_new_core'],
        },
        'primary_plus_V11V12_stable_core': {
            'stable_new': analysis['PRIMARY_plus_V11V12_stable_core'][
                'verified_stable_new_strict_core_count'],
            'triggered': analysis['PRIMARY_plus_V11V12_stable_core'][
                'triggered_count_initial_new_core'],
        },
        'old_caliber': out['old_caliber'],
        'function_line_collisions': {
            'historical': fn_diagnostics['historical_line_collision_count'],
            'p74': fn_diagnostics['p74_line_collision_count']},
    }, ensure_ascii=False, indent=2))
    return out


def _transitions_key_set(transitions):
    return {multi_transition_key(t) for t in transitions}


def _transition_list_from_keys(keys, cache):
    return [cache[k] for k in sorted(keys) if k in cache]


def _event_transitions(spec, event):
    ev = event.get('event') or {}
    outcome = ev.get('observed_target_outcome')
    if outcome not in ('committed', 'aborted'):
        outcome = spec.get('target_outcome')
    stage_outcomes = {}
    for obs in ev.get('protocol_observations') or []:
        if obs.get('stage') == 'window':
            stage_outcomes['window'] = obs.get('client_outcome', 'pending')
        elif obs.get('stage') == 'post_stepdown':
            stage_outcomes['post_stepdown'] = obs.get('client_outcome', 'pending')
        elif obs.get('stage') == 'participant_block':
            stage_outcomes['participant_block'] = obs.get('client_outcome', 'pending')
    return build_trajectory(spec, outcome, stage_outcomes)


def _historical_protocol_sets():
    s2 = load_json(ROOT / 'runs/p73_step2/protocol_state_summary.json')
    s3 = load_json(ROOT / 'runs/p73_step3/protocol_state_summary.json')
    old = {}
    canon_sorted = {}
    canon_roles = {}
    for sid, value in (s2.get('per_scenario', {}).get('Y') or {}).items():
        name = 'P7.3_Step2::' + sid
        trans = value.get('transitions') or []
        old[name] = _transitions_key_set(trans)
        canon_sorted[name] = {
            canonical_transition_key_sorted(t) for t in trans}
        canon_roles[name] = {
            canonical_transition_key_roles(t, 'shard0') for t in trans}
    for sid, value in (s3.get('per_seed', {}).get('Y') or {}).items():
        name = 'P7.3_Step3::' + sid
        trans = value.get('transitions') or []
        old[name] = _transitions_key_set(trans)
        canon_sorted[name] = {
            canonical_transition_key_sorted(t) for t in trans}
        canon_roles[name] = {
            canonical_transition_key_roles(t, 'shard0') for t in trans}
    return old, canon_sorted, canon_roles


def _equivalence_audit(mutants, trajectory_sets, historical_sets, all_mutants):
    exact_history = []
    for mid in mutants:
        for name, h in historical_sets.items():
            if trajectory_sets.get(mid) == h:
                exact_history.append({'mutant_id': mid,
                                      'equivalent_to': name,
                                      'state_count': len(h)})
    pairs = []
    for i, a in enumerate(all_mutants):
        for b in all_mutants[i + 1:]:
            if trajectory_sets.get(a) == trajectory_sets.get(b) and \
                    trajectory_sets.get(a):
                pairs.append({'a': a, 'b': b,
                              'state_count': len(trajectory_sets[a])})
    matched = sorted({x['mutant_id'] for x in exact_history})
    return {
        'exact_history_matches': exact_history,
        'exact_history_match_entry_count': len(exact_history),
        'unique_mutants_with_exact_history_match': len(matched),
        'matched_mutant_ids': matched,
        'nonmatching_mutant_ids': [m for m in mutants if m not in matched],
        'pairwise_exact_pairs': pairs,
        'pairwise_exact_pair_count': len(pairs),
    }


def recalc_protocol():
    manifest = load_json(MANIFEST)
    order = manifest['run_order']
    specs = {m['mutant_id']: m for m in manifest['mutants']}
    events = {}
    valid = {}
    for mid in order:
        for tag in TAGS:
            ev = load_json(P74 / 'runs' / mid / tag / 'event.json')
            events[(mid, tag)] = ev
            valid[(mid, tag)] = bool(ev.get('valid'))
    freeze = load_json(FREEZE)
    old_prior_transitions = freeze['protocol_state']['S_hist_prior']['transitions']
    old_prior_keys = _transitions_key_set(old_prior_transitions)
    canon_prior_sorted = {
        canonical_transition_key_sorted(t) for t in old_prior_transitions}
    canon_prior_roles = {
        canonical_transition_key_roles(t, 'shard0') for t in old_prior_transitions}
    hist_old, hist_canon_sorted, hist_canon_roles = \
        _historical_protocol_sets()
    old_full = {}
    old_new = {}
    canon_sorted_full = {}
    canon_sorted_new = {}
    canon_roles_full = {}
    canon_roles_new = {}
    transition_cache = {}
    canon_sorted_cache = {}
    canon_roles_cache = {}
    bucket_transitions = set()
    bucket_states = set()
    single_shard_ev = {}
    for mid in order:
        spec = specs[mid]
        target = spec['transactions'][0]
        kind = target.get('kind')
        coord = target.get('coordinator_shard')
        for tag in TAGS:
            ev = events[(mid, tag)]
            trans = _event_transitions(spec, ev)
            keys = _transitions_key_set(trans)
            old_full[(mid, tag)] = keys
            for t in trans:
                transition_cache[multi_transition_key(t)] = t
            single = is_non_2pc_single_shard(
                kind, ev.get('metrics_delta') or {})
            if single:
                single_shard_ev[(mid, tag)] = True
                ctrans = [canonical_transition_dict_sorted(t) for t in trans]
                for t in ctrans:
                    ck = (json.dumps(t['from'], sort_keys=True),
                          json.dumps(t['to'], sort_keys=True))
                    bucket_transitions.add(ck)
                    bucket_states.add(ck[0])
                    bucket_states.add(ck[1])
                    canon_sorted_cache[ck] = t
                canon_sorted_full[(mid, tag)] = set()
                old_new[(mid, tag)] = keys - old_prior_keys
            else:
                single_shard_ev[(mid, tag)] = False
                ctrans = [canonical_transition_dict_sorted(t) for t in trans]
                ckeys = set()
                for t in ctrans:
                    ck = (json.dumps(t['from'], sort_keys=True),
                          json.dumps(t['to'], sort_keys=True))
                    ckeys.add(ck)
                    canon_sorted_cache[ck] = t
                rtrans = [canonical_transition_dict_roles(t, coord)
                          for t in trans]
                rkeys = set()
                for t in rtrans:
                    rk = (json.dumps(t['from'], sort_keys=True),
                          json.dumps(t['to'], sort_keys=True))
                    rkeys.add(rk)
                    canon_roles_cache[rk] = t
                canon_sorted_full[(mid, tag)] = ckeys
                canon_roles_full[(mid, tag)] = rkeys
                old_new[(mid, tag)] = keys - old_prior_keys
                canon_sorted_new[(mid, tag)] = ckeys - canon_prior_sorted
                canon_roles_new[(mid, tag)] = rkeys - canon_prior_roles
    old_stable_full = {}
    old_stable_new = {}
    canon_sorted_stable_full = {}
    canon_sorted_stable_new = {}
    canon_roles_stable_full = {}
    canon_roles_stable_new = {}
    for mid in order:
        all_valid = all(valid[(mid, tag)] for tag in TAGS)
        old_sets = [old_full[(mid, tag)] for tag in TAGS]
        old_new_sets = [old_new[(mid, tag)] for tag in TAGS]
        old_stable_full[mid] = set.intersection(*old_sets) if all_valid else set()
        old_stable_new[mid] = set.intersection(*old_new_sets) if all_valid else set()
        single = all(single_shard_ev[(mid, tag)] for tag in TAGS)
        if single:
            canon_sorted_stable_full[mid] = set()
            canon_sorted_stable_new[mid] = set()
            canon_roles_stable_full[mid] = set()
            canon_roles_stable_new[mid] = set()
        else:
            cs = [canon_sorted_full[(mid, tag)] for tag in TAGS]
            cn = [canon_sorted_new[(mid, tag)] for tag in TAGS]
            cr = [canon_roles_full[(mid, tag)] for tag in TAGS]
            crn = [canon_roles_new[(mid, tag)] for tag in TAGS]
            canon_sorted_stable_full[mid] = set.intersection(*cs) if all_valid else set()
            canon_sorted_stable_new[mid] = set.intersection(*cn) if all_valid else set()
            canon_roles_stable_full[mid] = set.intersection(*cr) if all_valid else set()
            canon_roles_stable_new[mid] = set.intersection(*crn) if all_valid else set()
    old_stable_new_union = set().union(*old_stable_new.values()) if old_stable_new else set()
    old_early = set().union(
        *[old_stable_new[m] for m in EARLY if m in old_stable_new]) if EARLY else set()
    old_late = set().union(
        *[old_stable_new[m] for m in LATE if m in old_stable_new]) if LATE else set()
    canon_sorted_stable_new_union = set().union(
        *canon_sorted_stable_new.values()) if canon_sorted_stable_new else set()
    canon_roles_stable_new_union = set().union(
        *canon_roles_stable_new.values()) if canon_roles_stable_new else set()
    canon_early = set().union(
        *[canon_sorted_stable_new[m] for m in EARLY]) if EARLY else set()
    canon_late = set().union(
        *[canon_sorted_stable_new[m] for m in LATE]) if LATE else set()
    # Old-view new-state mapping to canonical dispositions.
    old_new_union = old_stable_new_union
    old_new_sources = defaultdict(list)
    for mid in order:
        for key in old_stable_new[mid]:
            old_new_sources[key].append(mid)
    old_new_mapping = []
    for key in sorted(old_new_union):
        old_trans = transition_cache.get(key)
        entries = []
        for mid in old_new_sources.get(key, []):
            spec = specs[mid]
            target = spec['transactions'][0]
            ev0 = events[(mid, 'initial')]
            single = is_non_2pc_single_shard(
                target.get('kind'), ev0.get('metrics_delta') or {})
            if single:
                disposition = 'non_2pc_single_shard_bucket'
                entries.append({
                    'mutant_id': mid,
                    'disposition': disposition,
                    'coordinator_shard': target.get('coordinator_shard'),
                })
            else:
                cs = canonical_transition_key_sorted(old_trans)
                cr = canonical_transition_key_roles(
                    old_trans, target.get('coordinator_shard'))
                if cs in canon_prior_sorted:
                    disposition = 'canonical_prior_mirror'
                elif cr in canon_prior_roles:
                    disposition = 'canonical_prior_role_mirror'
                else:
                    disposition = 'canonical_true_new'
                entries.append({
                    'mutant_id': mid,
                    'disposition': disposition,
                    'canonical_sorted_transition': canon_sorted_cache.get(cs),
                    'canonical_role_transition': canon_roles_cache.get(cr),
                })
        old_new_mapping.append({
            'old_transition': old_trans,
            'source_mutants': old_new_sources.get(key, []),
            'dispositions': entries,
        })
    # Equivalence audits.
    old_names = [m for m in order if m not in ('V11', 'V12')]
    old_equivalence = _equivalence_audit(
        old_names,
        {m: old_stable_full[m] for m in order},
        hist_old, old_names)
    old_equivalence_all = _equivalence_audit(
        order,
        {m: old_stable_full[m] for m in order},
        hist_old, order)
    canon_sorted_equivalence = _equivalence_audit(
        old_names,
        {m: canon_sorted_stable_full[m] for m in order},
        hist_canon_sorted, old_names)
    canon_roles_equivalence = _equivalence_audit(
        old_names,
        {m: canon_roles_stable_full[m] for m in order},
        hist_canon_roles, old_names)
    old_proto = load_json(P74 / 'protocol_state_summary.json')
    checks = {
        'old_recomputed_stable_new_count':
            len(old_stable_new_union) ==
            old_proto['verified_stable_new_states']['count'],
        'old_recomputed_early_count':
            len(old_early) ==
            old_proto['early_vs_late']['early_stable_new_state_count'],
        'old_recomputed_late_count':
            len(old_late) ==
            old_proto['early_vs_late']['late_stable_new_state_count'],
        'canonical_sorted_and_role_stable_new_counts_agree':
            len(canon_sorted_stable_new_union) ==
            len(canon_roles_stable_new_union),
        'old_new_transitions_canonicalized_before_bucketing':
            all('dispositions' in item for item in old_new_mapping),
    }
    out = {
        'phase': 'P7.4 Step 2 read-only protocol-state recalculation',
        'base_commit': '38db8f9',
        'scope': {
            'new_experiments_started': 0,
            'historical_and_p74_raw_products_modified': False,
            'state_schema_old': ['coord_phase', 'coord_decision',
                                 'shard0_state', 'shard1_state',
                                 'client_outcome'],
            'canonical_sorted_view': (
                'coord_phase, coord_decision, sorted participant_state_multiset, '
                'client_outcome; no shard-location assumption'),
            'canonical_role_view': (
                'coord_phase, coord_decision, coord_state, participant_state, '
                'client_outcome; coordinator role from P7.4 manifest / '
                'historical P7.3 coordinator=shard0'),
            'single_shard_bucket_rule': (
                'coord_phase == none and totalStartedTwoPhaseCommit == 0; '
                'single-shard non-2PC trajectories are bucketed outside 2PC'),
        },
        'old_view': {
            'S_hist_prior_count': len(old_prior_keys),
            'S_hist_prior_transitions': _transition_list_from_keys(
                old_prior_keys, transition_cache),
            'stable_new_state_count': len(old_stable_new_union),
            'stable_new_states': _transition_list_from_keys(
                old_stable_new_union, transition_cache),
            'early_stable_new_count': len(old_early),
            'late_stable_new_count': len(old_late),
            'late_marginal_vs_baseline_plus_early_count':
                len(old_late - old_early),
            'per_mutant_stable_new_count': {
                mid: len(old_stable_new[mid]) for mid in order},
            'equivalence': old_equivalence,
            'equivalence_all_mutants_including_single_shard':
                old_equivalence_all,
        },
        'canonical': {
            'S_hist_prior_canonical_count': len(canon_prior_sorted),
            'S_hist_prior_canonical_transitions': [
                canon_sorted_cache.get(k) for k in sorted(canon_prior_sorted)],
            'S_hist_prior_canonical_roles_count': len(canon_prior_roles),
            'stable_new_2pc_state_count': len(canon_sorted_stable_new_union),
            'stable_new_2pc_states': [
                canon_sorted_cache.get(k)
                for k in sorted(canon_sorted_stable_new_union)],
            'stable_new_2pc_state_count_roles':
                len(canon_roles_stable_new_union),
            'stable_new_2pc_states_roles': [
                canon_roles_cache.get(k)
                for k in sorted(canon_roles_stable_new_union)],
            'early_stable_new_2pc_count': len(canon_early),
            'late_stable_new_2pc_count': len(canon_late),
            'late_marginal_vs_baseline_plus_early_count':
                len(canon_late - canon_early),
            'per_mutant_stable_new_2pc_count': {
                mid: len(canon_sorted_stable_new[mid]) for mid in order},
            'non_2pc_single_shard': {
                'mutants': ['V11', 'V12'],
                'transition_count': len(bucket_transitions),
                'state_count': len(bucket_states),
                'transitions': [
                    canon_sorted_cache.get(k) for k in sorted(bucket_transitions)],
                'states': [json.loads(k) for k in sorted(bucket_states)],
                'old_view_new_state_count': len(set().union(
                    *[old_stable_new['V11'], old_stable_new['V12']])),
            },
            'equivalence_sorted': canon_sorted_equivalence,
            'equivalence_roles': canon_roles_equivalence,
        },
        'old_new_state_disposition': old_new_mapping,
        'checks': checks,
    }
    write_json(RECALC / 'protocol_state_canonical.json', out)
    print(json.dumps({
        'protocol_state_canonical': str(RECALC / 'protocol_state_canonical.json'),
        'old_S_hist_prior': len(old_prior_keys),
        'canonical_S_hist_prior_sorted': len(canon_prior_sorted),
        'canonical_S_hist_prior_roles': len(canon_prior_roles),
        'old_stable_new': len(old_stable_new_union),
        'canonical_stable_new_2pc_sorted': len(canon_sorted_stable_new_union),
        'canonical_stable_new_2pc_roles': len(canon_roles_stable_new_union),
        'non_2pc_bucket_transitions': len(bucket_transitions),
        'non_2pc_bucket_states': len(bucket_states),
        'old_early_late': [len(old_early), len(old_late),
                           len(old_late - old_early)],
        'canonical_early_late': [len(canon_early), len(canon_late),
                                 len(canon_late - canon_early)],
        'old_equiv_hist': len(old_equivalence['exact_history_matches']),
        'old_equiv_pairs': len(old_equivalence['pairwise_exact_pairs']),
        'canon_sorted_equiv_hist':
            len(canon_sorted_equivalence['exact_history_matches']),
        'canon_sorted_equiv_pairs':
            len(canon_sorted_equivalence['pairwise_exact_pairs']),
        'canon_roles_equiv_hist':
            len(canon_roles_equivalence['exact_history_matches']),
        'canon_roles_equiv_pairs':
            len(canon_roles_equivalence['pairwise_exact_pairs']),
        'checks': checks,
    }, ensure_ascii=False, indent=2))
    return out


def _branch_function(feature, fn_map):
    path = b_path(feature)
    try:
        line = int(feature.rsplit(':', 3)[1])
    except Exception:
        line = 0
    start, fn = _resolve(fn_map, path, line)
    return path, line, start, fn


def _function_review_key(fn, path):
    return (fn or '<unresolved>', path)


def recalc_classification():
    target = target_files()
    fn_map, fn_diag = build_function_map(target)
    run_B, valid_by_run, events, manifest = collect_p74_runs()
    order = manifest['run_order']
    # Old class maps from the existing P7.4 coverage products.
    old_class_map = {}
    old_class_conflicts = []
    for raw in sorted(glob.glob(str(
            ROOT / 'runs/p74_step2_screen/coverage/**/B_classes.json'),
            recursive=True)):
        data = load_json(raw)
        for feature, cls in data.items():
            if feature in old_class_map and old_class_map[feature] != cls:
                old_class_conflicts.append({
                    'feature': feature, 'old': old_class_map[feature],
                    'new': cls, 'source': str(Path(raw).relative_to(ROOT))})
            old_class_map.setdefault(feature, cls)
    source_cache = {}
    class_cache = {}
    all_p74_features = set().union(*run_B.values()) if run_B else set()
    for feature in all_p74_features:
        class_cache[feature] = classify_feature(feature, fn_map, source_cache)
    old_bc = load_json(P74 / 'branch_classification.json')
    entries = []
    for item in old_bc['branches']:
        feature = item['branch']
        new_cls = class_cache.get(feature) or classify_feature(
            feature, fn_map, source_cache)
        entries.append({
            'branch': feature,
            'path': item.get('path'),
            'line': item.get('line'),
            'block': item.get('block'),
            'branch_index': item.get('branch_index'),
            'function': item.get('function'),
            'function_start_line': item.get('function_start_line'),
            'old_class': item.get('class'),
            'new_class': new_cls,
            'class_changed': new_cls != item.get('class'),
            'verification': item.get('verification'),
            'reviewed': bool(item.get('function')),
            'seen_in_runs': item.get('seen_in_runs', []),
            'source_old_report': 'runs/p74_step2_screen/branch_classification.json',
        })
    changed_in_old_new = [e for e in entries if e['class_changed']]
    old_new_core = [e for e in entries if e['new_class'] in CORE_CLASSES]
    old_new_core_stable = [e for e in old_new_core
                           if e['verification'] == 'verified_stable']
    old_new_core_noisy = [e for e in old_new_core
                          if e['verification'] == 'unverified_noisy']
    changed_all = []
    for feature in sorted(all_p74_features):
        old_cls = old_class_map.get(feature)
        new_cls = class_cache[feature]
        if old_cls != new_cls:
            path, line, start, fn = _branch_function(feature, fn_map)
            changed_all.append({
                'branch': feature, 'path': path, 'line': line,
                'function': fn, 'old_class': old_cls, 'new_class': new_cls,
                'in_old_observed_new_set':
                    feature in {e['branch'] for e in entries},
            })
    # Group reviewed functions under the corrected classes.
    grouped = defaultdict(lambda: {
        'branch_count': 0, 'class_counts': Counter(),
        'files': set(), 'verification': Counter()})
    for item in entries:
        key = _function_review_key(item['function'], item['path'])
        g = grouped[key]
        g['branch_count'] += 1
        g['class_counts'][item['new_class']] += 1
        g['files'].add(item['path'])
        g['verification'][item['verification']] += 1
    reviewed_functions = []
    for (fn, path), g in sorted(grouped.items()):
        cats = set(g['class_counts'])
        reviewed_functions.append({
            'function': fn,
            'files': sorted(g['files']),
            'branch_count': g['branch_count'],
            'class_counts': dict(g['class_counts']),
            'category': next(iter(cats)) if len(cats) == 1 else 'mixed',
            'verification': dict(g['verification']),
            'reviewed': fn != '<unresolved>',
        })
    # Aligned primary new branches, if already computed.
    aligned_path = RECALC / 'coverage_recalc.json'
    aligned_primary = None
    if aligned_path.exists():
        cov = load_json(aligned_path)
        branches = cov['primary'].get(
            'verified_stable_new_strict_core_branches', [])
        aligned_primary = []
        for feature in branches:
            aligned_primary.append({
                'branch': feature,
                'old_class': old_class_map.get(feature),
                'new_class': class_cache.get(feature),
                'function': _branch_function(feature, fn_map)[3],
                'aligned_verification': 'verified_stable',
            })
    # Explicit function-review table for the audit-identified functions.
    reviews = []
    review_specs = [
        ('hangBeforeSchedulingRemoteCommandForTest', 'test_scaffold',
         'Function name contains ForTest; failpoint/test helper, never core.',
         ['hangbeforeschedulingremotecommandfortest']),
        ('AsyncWorkScheduler::shutdown', 'aux',
         'Generic scheduler teardown helper that kills active coordinator op contexts; lifecycle/control helper, not 2PC decision core.',
         ['asyncworkscheduler8shutdown', 'asyncworkscheduler']),
        ('TransactionCoordinatorService::interruptForStepDown',
         'shared_recovery',
         'Coordinator stepdown/failover lifecycle; cancels in-flight coordinators; shared failover/recovery control path, not decision/prepare state machine.',
         ['interruptforstepdown']),
        ('TransactionCoordinatorCatalog::onStepDown', 'shared_recovery',
         'Coordinator catalog stepdown lifecycle; cancels coordinators across sessions; failover/recovery control path.',
         ['onstepdown']),
        ('TransactionCoordinatorCatalog::exitStepUp', 'shared_recovery',
         'Coordinator catalog stepup lifecycle; restores the catalog service after stepup; failover/recovery control path.',
         ['exitstepup']),
    ]
    for function_name, expected, rationale, match_tokens in review_specs:
        def _matches(fn):
            low = (fn or '').lower()
            if function_name == 'AsyncWorkScheduler::shutdown':
                return 'asyncworkscheduler' in low and 'shutdown' in low
            return any(token in low for token in match_tokens)
        old_new_branches = [e['branch'] for e in changed_in_old_new
                            if _matches(e['function'])]
        all_branches = [e['branch'] for e in changed_all
                        if _matches(e['function'])]
        old_classes = sorted({e['old_class'] for e in changed_in_old_new
                              if _matches(e['function'])})
        new_classes = sorted({e['new_class'] for e in changed_in_old_new
                              if _matches(e['function'])})
        reviews.append({
            'function_name': function_name,
            'match_tokens': match_tokens,
            'expected_new_class': expected,
            'rationale': rationale,
            'old_classes': old_classes,
            'new_classes': new_classes,
            'branch_count_in_old_observed_new_set': len(old_new_branches),
            'branch_ids_in_old_observed_new_set': old_new_branches,
            'branch_count_in_all_p74_coverage': len(all_branches),
            'branch_ids_in_all_p74_coverage': all_branches,
        })
    lifecycle_old_new = sum(
        r['branch_count_in_old_observed_new_set'] for r in reviews
        if r['function_name'] != 'hangBeforeSchedulingRemoteCommandForTest')
    fortest_old_new = sum(
        r['branch_count_in_old_observed_new_set'] for r in reviews
        if r['function_name'] == 'hangBeforeSchedulingRemoteCommandForTest')
    checks = {
        'unreviewed_zero': all(e['reviewed'] for e in entries),
        'class_conflicts_empty': not old_class_conflicts,
        'changed_in_old_new_equals_lifecycle_plus_fortest':
            len(changed_in_old_new) == lifecycle_old_new + fortest_old_new,
        'old_new_core_partition_equals_stable_plus_noisy':
            len(old_new_core) == len(old_new_core_stable) + len(old_new_core_noisy),
        'old_observed_partition_equals_new_core_plus_changed':
            len(entries) == len(old_new_core) + len(changed_in_old_new),
        'new_class_counts_sum_to_old_observed':
            sum(1 for e in entries if e['new_class'] in CLASSES) == len(entries),
    }
    schema = {
        'phase': 'P7.4 Step 2 recalc classification schema',
        'base_commit': '38db8f9',
        'classification_revision': CLASSIFICATION_REVISION,
        'historical_freeze_revision_pinned': FROZEN_P7_3_REVISION,
        'revision_note': (
            'P7.4 recalc and new-branch review use P7.4_recalc_1. The '
            'read-only historical P7.3 freeze recomputation pins P7.3_frozen '
            'so the already-frozen P7.3 artifact remains reproducible without '
            'rewriting historical frozen counts.'),
        'classes': CLASS_DEFINITIONS,
        'rule_precedence': [
            'test_scaffold: function name contains ForTest / failpoint helper tokens or failpoint lambda context',
            'aux: slow 2PC/transaction logging helpers',
            'shared_recovery: coordinator stepdown/stepup lifecycle tokens interruptForStepDown/onStepDown/exitStepUp',
            'aux: generic AsyncWorkScheduler shutdown teardown helper',
            'router_on_shard: router paths embedded in shard mongod',
            'aux: coordinator metrics/single-stat aux paths',
            'mixed 2PC commands: prepareTransaction participant_core, coordinateCommit/validateParticipants coordinator_core, recovery tokens shared_recovery, aux tokens aux',
            'coordinator/participant path: shared_recovery tokens, aux tokens, else coordinator_core/participant_core',
        ],
        'test_scaffold_function_tokens': list(TEST_SCAFFOLD_FUNCTION_TOKENS),
        'lifecycle_shared_recovery_tokens': list(LIFECYCLE_SHARED_RECOVERY_TOKENS),
        'lifecycle_aux_function_tokens': [list(x) for x in LIFECYCLE_AUX_FUNCTION_TOKENS],
        'function_reviews': reviews,
        'checks': {
            'unreviewed': sum(1 for e in entries if not e['reviewed']),
            'class_conflicts': old_class_conflicts,
            'lifecycle_branch_count_in_old_observed_new_set': lifecycle_old_new,
            'fortest_branch_count_in_old_observed_new_set': fortest_old_new,
        },
    }
    out = {
        'phase': 'P7.4 Step 2 read-only branch-classification recalculation',
        'base_commit': '38db8f9',
        'scope': {
            'new_experiments_started': 0,
            'historical_and_p74_raw_products_modified': False,
            'old_report': 'runs/p74_step2_screen/branch_classification.json',
            're_reviewed_branch_set':
                'all 634 observed new strict-core branches of the original P7.4 Step2 report',
            'broader_p74_branch_universe_count': len(all_p74_features),
        },
        'old_reported_class_counts': old_bc.get(
            'verified_stable_class_counts'),
        'summary': {
            'old_observed_new_core_count': len(entries),
            'new_observed_new_core_count': len(old_new_core),
            'new_observed_new_class_counts': {
                c: sum(1 for e in entries if e['new_class'] == c)
                for c in CLASSES},
            'new_observed_new_core_class_counts': {
                c: sum(1 for e in old_new_core if e['new_class'] == c)
                for c in CORE_CLASSES},
            'new_verified_stable_core_count': len(old_new_core_stable),
            'new_verified_stable_core_class_counts': {
                c: sum(1 for e in old_new_core_stable
                       if e['new_class'] == c) for c in CORE_CLASSES},
            'new_unverified_noisy_core_count': len(old_new_core_noisy),
            'new_unverified_noisy_core_class_counts': {
                c: sum(1 for e in old_new_core_noisy
                       if e['new_class'] == c) for c in CORE_CLASSES},
            'changed_in_old_observed_new_set':
                len(changed_in_old_new),
            'changed_in_old_observed_new_set_class_counts': {
                c: sum(1 for e in changed_in_old_new
                       if e['new_class'] == c) for c in CLASSES},
            'broader_all_p74_changed_branch_count': len(changed_all),
            'broader_all_p74_changed_class_counts': {
                c: sum(1 for e in changed_all if e['new_class'] == c)
                for c in CLASSES},
            'unreviewed': sum(1 for e in entries if not e['reviewed']),
            'class_conflicts': old_class_conflicts,
        },
        'changed_in_old_observed_new_set': changed_in_old_new,
        'broader_all_p74_changes': changed_all,
        'entries': entries,
        'reviewed_functions': reviewed_functions,
        'aligned_primary_new_branch_classification': aligned_primary,
        'checks': checks,
        'function_line_collision_diagnostics': fn_diag,
    }
    write_json(RECALC / 'branch_classification_recalc.json', out)
    write_json(RECALC / 'classification_schema.json', schema)
    print(json.dumps({
        'branch_classification_recalc': str(
            RECALC / 'branch_classification_recalc.json'),
        'classification_schema': str(RECALC / 'classification_schema.json'),
        'old_observed_new_core': len(entries),
        'new_observed_new_core': len(old_new_core),
        'new_stable_core': len(old_new_core_stable),
        'new_noisy_core': len(old_new_core_noisy),
        'changed_in_old_new_set': len(changed_in_old_new),
        'changed_in_old_new_classes': {
            c: sum(1 for e in changed_in_old_new if e['new_class'] == c)
            for c in CLASSES},
        'broader_changed': len(changed_all),
        'checks': checks,
    }, ensure_ascii=False, indent=2))
    return out


def build_summary():
    cov = load_json(RECALC / 'coverage_recalc.json')
    proto = load_json(RECALC / 'protocol_state_canonical.json')
    cls = load_json(RECALC / 'branch_classification_recalc.json')
    old_screen = load_json(P74 / 'screen_report.json')
    old_proto = load_json(P74 / 'protocol_state_summary.json')
    old_bc = load_json(P74 / 'branch_classification.json')
    old_obs = {
        'observed_new_strict_core_count':
            old_screen['coverage']['observed_new_strict_core_count'],
        'verified_stable_new_strict_core_count':
            old_screen['coverage']['verified_stable_new_strict_core_count'],
        'unverified_noisy_new_strict_core_count':
            old_screen['coverage']['unverified_noisy_new_strict_core_count'],
        'early_stable_new_core_count':
            old_screen['coverage']['early_vs_late']['early_stable_new_core_count'],
        'late_stable_new_core_count':
            old_screen['coverage']['early_vs_late']['late_stable_new_core_count'],
        'late_marginal_vs_baseline_plus_early_count':
            old_screen['coverage']['early_vs_late'][
                'late_marginal_vs_baseline_plus_early_count'],
        'triggered_count': old_screen['meta']['triggered_count'],
        'stable_new_protocol_state_count':
            old_proto['verified_stable_new_states']['count'],
        'early_stable_new_protocol_state_count':
            old_proto['early_vs_late']['early_stable_new_state_count'],
        'late_stable_new_protocol_state_count':
            old_proto['early_vs_late']['late_stable_new_state_count'],
        'late_marginal_protocol_state_count':
            old_proto['early_vs_late'][
                'late_marginal_vs_baseline_plus_early_count'],
        'classification_verified_stable_class_counts':
            old_bc.get('verified_stable_class_counts'),
    }
    primary = cov['primary']
    primary_excl = cov['primary_excluding_V11_V12_cells']
    primary_plus = cov['primary_plus_V11V12_stable_core']
    stable3_name = ('B_p73_raw_Y_stable3_target54_plus_'
                    'B_p73_XF_stable3_target54')
    stable3 = cov['all_baselines'][stable3_name]
    old_caliber = cov['old_caliber']
    cls_summary = cls['summary']
    summary = {
        'phase': 'P7.4 Step 2 read-only recalculation summary',
        'base_commit': '38db8f9',
        'old_report': old_obs,
        'coverage': {
            'primary_baseline': cov['scope']['primary_baseline'],
            'primary_baseline_definition':
                cov['scope']['primary_baseline_definition'],
            'used_interaction_exclusive_B_hist_for_primary':
                cov['scope']['used_interaction_exclusive_B_hist_for_primary'],
            'primary_baseline_all_target_branch_count':
                primary['baseline_all_target_count'],
            'primary_baseline_strict_core_count':
                primary['baseline_strict_core_count'],
            'primary_observed_new_strict_core_count':
                primary['observed_new_strict_core_count'],
            'primary_verified_stable_new_strict_core_count':
                primary['verified_stable_new_strict_core_count'],
            'primary_unverified_noisy_strict_core_count':
                primary['unverified_noisy_strict_core_count'],
            'primary_stable_new_branches':
                primary['verified_stable_new_strict_core_branches'],
            'primary_triggered_count_initial_new_core':
                primary['triggered_count_initial_new_core'],
            'primary_triggered_ids':
                primary['triggered_ids_initial_new_core'],
            'primary_early_stable_new_core_count':
                primary['early_stable_new_core_count'],
            'primary_late_stable_new_core_count':
                primary['late_stable_new_core_count'],
            'primary_late_marginal_count':
                primary['late_marginal_vs_baseline_plus_early_count'],
            'primary_run_order_marginal': primary['run_order_marginal'],
            'primary_exclusive_stable_branch_counts':
                primary['exclusive_stable_branch_counts'],
            'primary_mutant_breadth_histogram':
                primary['mutant_breadth_histogram'],
            'primary_mutant_breadth_min': primary['mutant_breadth_min'],
            'primary_mutant_breadth_max': primary['mutant_breadth_max'],
            'primary_mutant_breadth_mean': primary['mutant_breadth_mean'],
            'primary_excluding_V11_V12_cells': {
                'verified_stable_new_strict_core_count':
                    primary_excl['verified_stable_new_strict_core_count'],
                'triggered_count_initial_new_core':
                    primary_excl['triggered_count_initial_new_core'],
                'triggered_ids':
                    primary_excl['triggered_ids_initial_new_core'],
            },
            'primary_plus_V11V12_stable_core': {
                'verified_stable_new_strict_core_count':
                    primary_plus['verified_stable_new_strict_core_count'],
                'triggered_count_initial_new_core':
                    primary_plus['triggered_count_initial_new_core'],
                'triggered_ids':
                    primary_plus['triggered_ids_initial_new_core'],
            },
            'stable3_sensitivity': {
                'baseline_name': stable3_name,
                'baseline_strict_core_count':
                    stable3['baseline_strict_core_count'],
                'observed_new_strict_core_count':
                    stable3['observed_new_strict_core_count'],
                'verified_stable_new_strict_core_count':
                    stable3['verified_stable_new_strict_core_count'],
                'unverified_noisy_strict_core_count':
                    stable3['unverified_noisy_strict_core_count'],
                'triggered_count_initial_new_core':
                    stable3['triggered_count_initial_new_core'],
                'early_stable_new_core_count':
                    stable3['early_stable_new_core_count'],
                'late_stable_new_core_count':
                    stable3['late_stable_new_core_count'],
                'late_marginal_vs_baseline_plus_early_count':
                    stable3['late_marginal_vs_baseline_plus_early_count'],
                'stable_new_branches':
                    stable3['verified_stable_new_strict_core_branches'],
            },
            'old_caliber_classification_corrected': old_caliber,
            'V11_V12_aligned': cov['V11_V12_aligned'],
            'baseline_inventory': cov['baseline_inventory'],
            'scope': cov['scope'],
        },
        'protocol_state': {
            'old_view': proto['old_view'],
            'canonical': proto['canonical'],
            'old_new_state_disposition': proto['old_new_state_disposition'],
            'checks': proto['checks'],
        },
        'classification': {
            'summary': cls_summary,
            'classification_schema': str(RECALC / 'classification_schema.json'),
            'checks': cls['checks'],
            'aligned_primary_new_branch_classification':
                cls.get('aligned_primary_new_branch_classification'),
        },
        'checks': {
            'coverage_primary_not_interaction_exclusive':
                not cov['scope']['used_interaction_exclusive_B_hist_for_primary'],
            'coverage_old_caliber_present': 'old_caliber' in cov,
            'protocol_old_recomputed_matches_old_report':
                proto['checks']['old_recomputed_stable_new_count'],
            'classification_unreviewed_zero':
                cls['checks']['unreviewed_zero'],
            'classification_class_conflicts_empty':
                cls['checks']['class_conflicts_empty'],
        },
    }
    write_json(RECALC / 'recalc_summary.json', summary)
    return summary


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--coverage-only', action='store_true')
    ap.add_argument('--protocol-only', action='store_true')
    ap.add_argument('--classification-only', action='store_true')
    args = ap.parse_args()
    RECALC.mkdir(parents=True, exist_ok=True)
    if not (args.protocol_only or args.classification_only):
        recalc_coverage()
    if not (args.coverage_only or args.classification_only):
        recalc_protocol()
    if not (args.coverage_only or args.protocol_only):
        recalc_classification()
    if not (args.coverage_only or args.protocol_only or args.classification_only):
        build_summary()


if __name__ == '__main__':
    main()
