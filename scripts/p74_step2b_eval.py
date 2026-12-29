#!/usr/bin/env python3
"""P7.4 Step 2b evaluation: aligned coverage, protocol states and gate.

Reads only existing raw products.  Coverage is evaluated against the frozen
0ed3b17 baseline and additionally relative to P7.3 union P7.4 Step2.  Observer
reporting branches (currentOp/serverStatus transaction-coordinator reporting)
are audited separately from protocol-core branches.
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
sys.path.insert(0, str(ROOT / 'scripts'))

import p74_step2_recalc as R  # noqa: E402
from p74_step2b_protocol import observer_reporting_function  # noqa: E402

FORMAL = ROOT / 'runs/p74_step2b'
PREFLIGHT = FORMAL / 'preflight'
CONTROLS = FORMAL / 'controls'
TAGS = ('initial', 'repro_1', 'repro_2')
CORE_CLASSES = ('coordinator_core', 'participant_core')


def load_json(p):
    return json.loads(Path(p).read_text())


def write_json(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str))


def merge_fn_maps(hist_map, extra_by_path):
    merged = {}
    for path in sorted(set(hist_map) | set(extra_by_path)):
        items = dict(hist_map.get(path, []))
        items.update(extra_by_path.get(path, {}))
        merged[path] = sorted(items.items())
    return merged


def baseline_context():
    target = R.target_files()
    fn_map, diag = R.build_function_map(target)
    class_cache = {}
    source_cache = {}
    units, file_counts, gate_y, gate_counts, replacements = \
        R.collect_historical_units()
    p73y = R.filter_target(
        R.union_sets(R.units_for(units, 'p73s2', ('Y',)).values())
        | R.union_sets(R.units_for(units, 'p73s3', ('Y',)).values()), target)
    p73xf = R.filter_target(
        R.union_sets(R.units_for(units, 'p73s2', ('X', 'F')).values())
        | R.union_sets(R.units_for(units, 'p73s3', ('X', 'F')).values()), target)
    historical_all = p73y | p73xf
    historical_core = R.core_of(
        historical_all, fn_map, class_cache, source_cache)
    p74_B, valid, events, manifest = R.collect_p74_runs()
    p74_union = set().union(*p74_B.values())
    p74_stable = set()
    for mid in manifest['run_order']:
        p74_stable |= set.intersection(
            *[p74_B[(mid, tag)] for tag in TAGS])
    p74_union_core = R.core_of(
        p74_union, fn_map, class_cache, source_cache)
    p74_stable_core = R.core_of(
        p74_stable, fn_map, class_cache, source_cache)
    v11v12_stable = set()
    v11v12_observed = set()
    v11v12_stable_core = set()
    v11v12_observed_core = set()
    for mid in ('V11', 'V12'):
        sets = [p74_B[(mid, tag)] for tag in TAGS]
        stable = set.intersection(*sets)
        v11v12_stable |= stable
        v11v12_observed |= set().union(*sets)
        v11v12_stable_core |= R.core_of(
            stable, fn_map, class_cache, source_cache)
        v11v12_observed_core |= set().union(*[
            R.core_of(p74_B[(mid, tag)], fn_map, class_cache,
                      source_cache) for tag in TAGS])
    return {
        'target': target,
        'fn_map_hist': fn_map,
        'function_map_diagnostics': diag,
        'historical_all': historical_all,
        'historical_core': historical_core,
        'p73_raw_Y_target54_count': len(p73y),
        'p73_XF_target54_count': len(p73xf),
        'p73_Step2_used_replacements': replacements,
        'p74_union_all': p74_union,
        'p74_union_core': p74_union_core,
        'p74_stable_all': p74_stable,
        'p74_stable_core': p74_stable_core,
        'v11v12_stable_all': v11v12_stable,
        'v11v12_observed_all': v11v12_observed,
        'v11v12_stable_core': v11v12_stable_core,
        'v11v12_observed_core': v11v12_observed_core,
    }


def build_cohort_classifier(target, cohort_root):
    hist_map, diag = R.build_function_map(target)
    cohort_root = Path(cohort_root).resolve()
    rel = cohort_root.relative_to(ROOT.resolve())
    pattern = f'{rel}/coverage/*/*/*/function_starts.json'
    extra, files, collisions, samples = R._merge_function_starts(
        [pattern], set(target))
    merged = merge_fn_maps(hist_map, extra)
    return merged, {
        'historical_function_map_diagnostics': diag,
        'cohort_function_starts_file_count': len(files),
        'cohort_function_line_collision_count': collisions,
        'cohort_function_collision_samples': samples,
    }


def parse_branch(feature):
    path = R.b_path(feature)
    parts = feature.rsplit(':', 3)
    try:
        line, block, index = int(parts[1]), int(parts[2]), int(parts[3])
    except Exception:
        line = block = index = 0
    return path, line, block, index


def semantic_label(fn, path, cls):
    if observer_reporting_function(fn, path):
        return 'observer_reporting'
    if cls not in CORE_CLASSES:
        return 'non_core_' + str(cls)
    low = (fn or '').lower()
    for token in ('reportstate', 'reportcoordinators', 'reportmetrics',
                  'curop', 'currentop', 'tostring'):
        if token in low:
            return 'observer_reporting_suspect'
    return 'protocol_core'


def load_cohort_runs(cohort_root, manifest, classifier):
    class_cache = {}
    source_cache = {}
    runs = {}
    conflicts = []
    merged_vs_bclass = []
    unreviewed = []
    all_branches = set()
    for spec in manifest['mutants']:
        mid = spec['mutant_id']
        for tag in TAGS:
            event_path = cohort_root / 'runs' / mid / tag / 'event.json'
            if not event_path.exists():
                runs[(mid, tag)] = None
                continue
            event = load_json(event_path)
            B_role = {}
            class_map = {}
            for role in ('config', 'shard0', 'shard1'):
                bp = cohort_root / 'coverage' / mid / tag / role / 'B_features.json'
                cp = cohort_root / 'coverage' / mid / tag / role / 'B_classes.json'
                B = set(load_json(bp)) if bp.exists() else set()
                B_role[role] = B
                if cp.exists():
                    cm = load_json(cp)
                    for feature, cls in cm.items():
                        if feature in class_map and class_map[feature] != cls:
                            conflicts.append({
                                'mutant_id': mid, 'tag': tag, 'role': role,
                                'feature': feature,
                                'old': class_map[feature], 'new': cls,
                            })
                        class_map.setdefault(feature, cls)
            B_cluster = set().union(*B_role.values()) if B_role else set()
            all_branches |= B_cluster
            for feature in B_cluster:
                if feature not in class_cache:
                    class_cache[feature] = R.classify_feature(
                        feature, classifier, source_cache)
                merged_cls = class_cache[feature]
                b_cls = class_map.get(feature)
                if b_cls is not None and b_cls != merged_cls:
                    merged_vs_bclass.append({
                        'mutant_id': mid, 'tag': tag,
                        'feature': feature, 'bclass': b_cls,
                        'merged': merged_cls,
                    })
                path, line, block, index = parse_branch(feature)
                start, fn = R._resolve(classifier, path, line)
                if not fn:
                    unreviewed.append({
                        'mutant_id': mid, 'tag': tag,
                        'feature': feature, 'path': path, 'line': line,
                    })
            B_core = {f for f in B_cluster
                      if class_cache[f] in CORE_CLASSES}
            runs[(mid, tag)] = {
                'event': event,
                'valid': bool(event.get('valid')),
                'B_role': B_role,
                'B_cluster': B_cluster,
                'B_core': B_core,
                'class_map': class_map,
                'merged_class_map': {
                    f: class_cache[f] for f in B_cluster},
                'event_path': str(event_path),
            }
    branch_info = {}
    for feature in sorted(all_branches):
        path, line, block, index = parse_branch(feature)
        start, fn = R._resolve(classifier, path, line)
        cls = class_cache.get(feature)
        branch_info[feature] = {
            'feature': feature,
            'path': path, 'line': line, 'block': block,
            'branch_index': index,
            'function': fn,
            'function_start_line': start,
            'class': cls,
            'semantic_label': semantic_label(fn, path, cls),
        }
    return {
        'runs': runs,
        'branch_info': branch_info,
        'all_branches': all_branches,
        'b_class_conflicts': conflicts,
        'merged_vs_bclass_conflicts': merged_vs_bclass,
        'unreviewed': unreviewed,
    }


def load_branch_union(root):
    union = set()
    for p in sorted((root / 'coverage').glob('*/*/*/B_features.json')):
        union |= set(load_json(p))
    return union


def stable_operator_sets(runs, mutants, set_func):
    per_operator = {}
    observed = set()
    stable = set()
    all_valid = True
    for mid in mutants:
        tag_sets = []
        valid = True
        for tag in TAGS:
            run = runs.get((mid, tag))
            if run is None or not run.get('valid'):
                valid = False
                all_valid = False
                tag_sets.append(None)
            else:
                tag_sets.append(set_func(run))
        present = [s for s in tag_sets if s is not None]
        observed_mid = set().union(*present) if present else set()
        stable_mid = (set.intersection(*present)
                      if valid and len(present) == len(TAGS) else set())
        per_operator[mid] = {
            'valid_all_three': valid,
            'tag_sets': tag_sets,
            'observed': observed_mid,
            'stable': stable_mid,
            'noisy': observed_mid - stable_mid,
        }
        observed |= observed_mid
        stable |= stable_mid
    return per_operator, observed, stable, all_valid


def contribution_metrics(stable_by_mid, order):
    branches = set().union(*stable_by_mid.values()) if stable_by_mid else set()
    per_mid = {}
    breadth = Counter()
    for mid in order:
        s = stable_by_mid.get(mid, set())
        others = set().union(*[
            stable_by_mid.get(o, set()) for o in order if o != mid]) \
            if len(order) > 1 else set()
        exclusive = s - others
        per_mid[mid] = {
            'stable_count': len(s),
            'exclusive_count': len(exclusive),
            'shared_count': len(s - exclusive),
            'exclusive_branches': sorted(exclusive),
        }
        for b in s:
            breadth[b] += 1
    return {
        'total_stable_union': len(branches),
        'total_exclusive': len(set().union(*[
            set(m['exclusive_branches']) for m in per_mid.values()])),
        'shared_branch_count': sum(1 for v in breadth.values() if v >= 2),
        'breadth_histogram': {str(k): v
                              for k, v in sorted(Counter(breadth.values()).items())},
        'per_operator': per_mid,
    }


def analyze_coverage(cohort_root, manifest, cohort_label, baselines,
                     controls_root=None):
    classifier, classifier_diag = build_cohort_classifier(
        baselines['target'], cohort_root)
    cohort = load_cohort_runs(cohort_root, manifest, classifier)
    runs = cohort['runs']
    order = manifest['run_order']
    mutants = order
    control_union = load_branch_union(controls_root) if controls_root else set()
    # Raw stable new vs the frozen 0ed3b17 strict-core baseline.
    raw_sets = {}
    for mid in mutants:
        raw_sets[mid] = {
            tag: (runs[(mid, tag)]['B_core']
                  - baselines['historical_core'])
            if runs[(mid, tag)] and runs[(mid, tag)]['valid'] else None
            for tag in TAGS
        }
    per_operator = {}
    observed_raw = set()
    stable_raw = set()
    all_valid = True
    for mid in mutants:
        present = [raw_sets[mid][tag] for tag in TAGS
                   if raw_sets[mid][tag] is not None]
        valid = all(raw_sets[mid][tag] is not None for tag in TAGS)
        all_valid = all_valid and valid
        observed_mid = set().union(*present) if present else set()
        stable_mid = set.intersection(*present) if valid else set()
        per_operator[mid] = {
            'valid_all_three': valid,
            'initial_new': len(raw_sets[mid]['initial']) if raw_sets[mid]['initial'] is not None else None,
            'observed_new': len(observed_mid),
            'stable_new': len(stable_mid),
            'noisy': len(observed_mid - stable_mid),
            'observed_branches': sorted(observed_mid),
            'stable_branches': sorted(stable_mid),
            'noisy_branches': sorted(observed_mid - stable_mid),
            'tag_counts': {
                tag: (len(raw_sets[mid][tag])
                      if raw_sets[mid][tag] is not None else None)
                for tag in TAGS},
        }
        observed_raw |= observed_mid
        stable_raw |= stable_mid
    # Semantic audit of stable raw-new branches.
    reporting = {b for b in stable_raw
                 if cohort['branch_info'][b]['semantic_label'] ==
                 'observer_reporting'}
    reporting_suspect = {b for b in stable_raw
                         if cohort['branch_info'][b]['semantic_label'] ==
                         'observer_reporting_suspect'}
    reporting_all = reporting | reporting_suspect
    operator_classes = {
        spec['mutant_id']: spec.get('operator_class')
        for spec in manifest['mutants']}
    # Variant stable sets.
    variants = {}
    for name, subtract in (
            ('raw', set()),
            ('single_shard_subtracted', baselines['v11v12_stable_all']),
            ('p74_observed_net', baselines['p74_union_all']),
            ('p74_stable_net', baselines['p74_stable_all']),
            ('observer_control_net', control_union),
            ('protocol_core_primary',
             baselines['v11v12_stable_all'] | reporting_all),
            ('protocol_core_step2b',
             baselines['v11v12_stable_all'] | reporting_all
             | baselines['p74_union_all']),
            ('protocol_core_primary_observer_controlled',
             baselines['v11v12_stable_all'] | control_union | reporting_all),
            ('protocol_core_step2b_observer_controlled',
             baselines['v11v12_stable_all'] | control_union | reporting_all
             | baselines['p74_union_all']),
    ):
        stable_variant = stable_raw - subtract
        observed_variant = observed_raw - subtract
        stable_by_mid = {}
        observed_by_mid = {}
        for mid in mutants:
            s = set(per_operator[mid]['stable_branches']) - subtract
            o = set(per_operator[mid]['observed_branches']) - subtract
            stable_by_mid[mid] = s
            observed_by_mid[mid] = o
        variants[name] = {
            'subtracted_branch_count': len(subtract),
            'observed_new_count': len(observed_variant),
            'stable_new_count': len(stable_variant),
            'noisy_count': len(observed_variant - stable_variant),
            'stable_branches': sorted(stable_variant),
            'observed_branches': sorted(observed_variant),
            'noisy_branches': sorted(observed_variant - stable_variant),
            'per_operator': {
                mid: {
                    'stable_count': len(stable_by_mid[mid]),
                    'observed_count': len(observed_by_mid[mid]),
                    'noisy_count': len(observed_by_mid[mid] - stable_by_mid[mid]),
                } for mid in mutants},
            'contributions': contribution_metrics(stable_by_mid, mutants),
            'operator_classes_with_stable_new': sorted({
                operator_classes.get(mid) for mid in mutants
                if stable_by_mid.get(mid)}),
        }
    # Exact branch semantic listing for stable raw new.
    semantic_branches = []
    for b in sorted(stable_raw):
        info = dict(cohort['branch_info'][b])
        info['excluded_from_protocol_gate'] = (
            info['semantic_label'] in
            ('observer_reporting', 'observer_reporting_suspect'))
        semantic_branches.append(info)
    observer_reporting_branches = []
    for b in sorted(reporting_all):
        info = dict(cohort['branch_info'][b])
        observer_reporting_branches.append(info)
    class_counts = Counter(info['class'] for info in
                           cohort['branch_info'].values())
    function_counts = Counter(
        (info['path'], info['function'], info['class'],
         info['semantic_label'])
        for info in cohort['branch_info'].values())
    function_reviews = [
        {'path': k[0], 'function': k[1], 'class': k[2],
         'semantic_label': k[3], 'branch_count': v}
        for k, v in sorted(function_counts.items(),
                           key=lambda kv: (-kv[1], kv[0][0], str(kv[0][1])))
    ]
    out = {
        'phase': 'P7.4 Step 2b coverage evaluation',
        'base_commit': '0ed3b17',
        'cohort': cohort_label,
        'baseline': {
            'primary_baseline': (
                'B_p73_raw_Y_union_target54_union_B_p73_XF_union_target54'),
            'historical_all_count': len(baselines['historical_all']),
            'historical_strict_core_count': len(baselines['historical_core']),
            'p73_raw_Y_target54_count':
                baselines['p73_raw_Y_target54_count'],
            'p73_XF_target54_count':
                baselines['p73_XF_target54_count'],
            'p74_step2_union_all_count': len(baselines['p74_union_all']),
            'p74_step2_union_core_count': len(baselines['p74_union_core']),
            'p74_step2_stable_all_count': len(baselines['p74_stable_all']),
            'p74_step2_stable_core_count': len(baselines['p74_stable_core']),
            'p74_step2_union_all': sorted(baselines['p74_union_all']),
            'p74_step2_stable_all': sorted(baselines['p74_stable_all']),
            'v11v12_stable_core_count':
                len(baselines['v11v12_stable_core']),
            'v11v12_observed_core_count':
                len(baselines['v11v12_observed_core']),
            'v11v12_stable_core': sorted(baselines['v11v12_stable_core']),
            'control_branch_union_count': len(control_union),
            'control_branch_union': sorted(control_union),
        },
        'classification': {
            'revision': 'P7.4_recalc_1',
            'all_branches_count': len(cohort['all_branches']),
            'class_counts': dict(class_counts),
            'unreviewed_count': len(cohort['unreviewed']),
            'unreviewed': cohort['unreviewed'],
            'b_class_conflicts_count': len(cohort['b_class_conflicts']),
            'b_class_conflicts': cohort['b_class_conflicts'],
            'merged_vs_bclass_conflicts_count':
                len(cohort['merged_vs_bclass_conflicts']),
            'merged_vs_bclass_conflicts':
                cohort['merged_vs_bclass_conflicts'][:100],
            'classifier_diagnostics': classifier_diag,
            'function_reviews': function_reviews,
            'observer_reporting_branch_count': len(observer_reporting_branches),
            'observer_reporting_branches': observer_reporting_branches,
        },
        'operators': {
            mid: {
                'operator_class': operator_classes.get(mid),
                **per_operator[mid],
            } for mid in mutants},
        'observed_raw_new_core_count': len(observed_raw),
        'stable_raw_new_core_count': len(stable_raw),
        'noisy_raw_new_core_count': len(observed_raw - stable_raw),
        'all_formal_runs_valid': all_valid,
        'observer_reporting_stable_branch_count': len(reporting),
        'observer_reporting_suspect_stable_branch_count':
            len(reporting_suspect),
        'semantic_audit_stable_branches': semantic_branches,
        'variants': variants,
        'operator_class_counts': dict(Counter(
            operator_classes.values())),
        'gate_metrics': {
            'protocol_core_primary_stable_new':
                variants['protocol_core_primary']['stable_new_count'],
            'protocol_core_step2b_stable_new':
                variants['protocol_core_step2b']['stable_new_count'],
            'compatibility_canonical_stable_new': None,
            'operator_classes_with_protocol_core_stable_new':
                variants['protocol_core_step2b'][
                    'operator_classes_with_stable_new'],
            'operator_classes_with_protocol_core_primary_stable_new':
                variants['protocol_core_primary'][
                    'operator_classes_with_stable_new'],
        },
    }
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--cohort-root', type=Path, default=FORMAL)
    ap.add_argument('--manifest', type=Path, default=None)
    ap.add_argument('--controls-root', type=Path, default=CONTROLS)
    ap.add_argument('--label', default='formal')
    ap.add_argument('--out', type=Path, default=FORMAL / 'coverage_eval.json')
    args = ap.parse_args()
    cohort_root = (args.cohort_root if args.cohort_root.is_absolute()
                   else ROOT / args.cohort_root)
    manifest_path = args.manifest or (cohort_root / 'operator_manifest.json')
    manifest = load_json(manifest_path)
    baselines = baseline_context()
    result = analyze_coverage(
        cohort_root, manifest, args.label, baselines,
        controls_root=args.controls_root)
    write_json(args.out, result)
    print(json.dumps({
        'out': str(args.out),
        'cohort': args.label,
        'operators': len(manifest['mutants']),
        'observed_raw_new_core': result['observed_raw_new_core_count'],
        'stable_raw_new_core': result['stable_raw_new_core_count'],
        'noisy_raw_new_core': result['noisy_raw_new_core_count'],
        'all_formal_runs_valid': result['all_formal_runs_valid'],
        'observer_reporting_stable': result[
            'observer_reporting_stable_branch_count'],
        'variants': {
            k: {
                'stable_new': v['stable_new_count'],
                'observed_new': v['observed_new_count'],
                'noisy': v['noisy_count'],
            } for k, v in result['variants'].items()},
        'unreviewed': result['classification']['unreviewed_count'],
        'b_class_conflicts':
            result['classification']['b_class_conflicts_count'],
        'merged_vs_bclass_conflicts':
            result['classification']['merged_vs_bclass_conflicts_count'],
    }, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
