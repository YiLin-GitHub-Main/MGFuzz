#!/usr/bin/env python3
"""P7.4 Step 4a seed pool, mutation operators and feedback extraction.

The shared initial pool is the frozen 24-cell P7.4 Step 2 space (V01--V24).
The mutation-operator space adds W01--W08 (the Step 2b 2PC operators) plus
three parameter mutators.  Rewards use the frozen P7.4_recalc_1 strict
protocol-core rule with the 15 observer_reporting branches removed, and the
role-agnostic canonical 2PC compatibility trajectories with single-shard /
non-2PC trajectories removed.  server_observed_v1 is never read for rewards.
"""
from __future__ import annotations

import copy
import hashlib
import json
import random
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
sys.path.insert(0, str(ROOT / 'scripts'))

import p74_step2_recalc as R  # noqa: E402
import p74_step2b_eval as E  # noqa: E402
from p74_protocol_state_canonical import (  # noqa: E402
    canonical_transition_key_sorted)
from p74_step2b_protocol import compat_trajectory  # noqa: E402

# Static contracts shipped with the code release.  Historical runs/ paths are
# kept only as development fallbacks; a clean checkout needs no runs/.
BASELINE_DIR = ROOT / 'config/baselines'
RUNS_STEP2_SCREEN = ROOT / 'runs/p74_step2_screen'
RUNS_STEP2B = ROOT / 'runs/p74_step2b'
RUNS_FREEZE = ROOT / 'runs/p73_freeze/p73_final_baseline_freeze.json'
RUNS_CLASSIFICATION = RUNS_STEP2B / 'branch_classification.json'
STEP2_SCREEN = (BASELINE_DIR if (BASELINE_DIR / 'mutation_manifest.json').exists()
                else RUNS_STEP2_SCREEN)
STEP2B = (BASELINE_DIR if (BASELINE_DIR / 'operator_manifest.json').exists()
          else RUNS_STEP2B)
FREEZE = (BASELINE_DIR / 'p73_final_baseline_freeze.json'
          if (BASELINE_DIR / 'p73_final_baseline_freeze.json').exists()
          else RUNS_FREEZE)
CLASSIFICATION = (BASELINE_DIR / 'branch_classification.json'
                  if (BASELINE_DIR / 'branch_classification.json').exists()
                  else RUNS_CLASSIFICATION)
RUNTIME_BASELINE = BASELINE_DIR / 'p74_step4_runtime_baseline.json'
W_OPERATORS = ('W01', 'W02', 'W03', 'W04', 'W05', 'W06', 'W07', 'W08')
PARAM_OPERATORS = ('P_AMOUNT', 'P_READ_CONCERN', 'P_WRITE_CONCERN')
MUTATION_OPERATORS = W_OPERATORS + PARAM_OPERATORS
READ_CONCERNS = ('local', 'majority', 'snapshot')
WRITE_CONCERN_LABELS = ('majority', 'w1')
AMOUNTS = (1, 5, 10, 20, 50, 100)

_CACHE = {}


def load_json(p):
    return json.loads(Path(p).read_text())


def write_json(p, obj):
    p = Path(p)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str))


def initial_seed_pool():
    """Frozen P7.4 Step 2 24-cell seed pool; shared by every policy."""
    if 'initial_pool' in _CACHE:
        return copy.deepcopy(_CACHE['initial_pool'])
    manifest = load_json(STEP2_SCREEN / 'mutation_manifest.json')
    pool = []
    for spec in manifest['mutants']:
        item = copy.deepcopy(spec)
        item['seed_id'] = item['mutant_id']
        item['step4_source'] = 'initial_V'
        item['parent_seed_id'] = None
        item['mutation_operator'] = None
        item['generation'] = 0
        item['seed_pool'] = 'P7.4_Step2_V01_V24'
        pool.append(item)
    _CACHE['initial_pool'] = copy.deepcopy(pool)
    return copy.deepcopy(pool)


def w_operator_specs():
    if 'w_specs' in _CACHE:
        return copy.deepcopy(_CACHE['w_specs'])
    manifest = load_json(STEP2B / 'operator_manifest.json')
    specs = {m['mutant_id']: copy.deepcopy(m) for m in manifest['mutants']}
    _CACHE['w_specs'] = specs
    return copy.deepcopy(specs)


def mutation_operator_ids():
    return list(MUTATION_OPERATORS)


def _apply_w_parameters(candidate, parent):
    parent_target = (parent.get('transactions') or [{}])[0]
    candidate_target = (candidate.get('transactions') or [{}])[0]
    parent_amount = None
    for op in parent_target.get('operations') or []:
        if 'amount' in op:
            parent_amount = int(op['amount'])
            break
    if parent_amount is not None:
        for op in candidate_target.get('operations') or []:
            op['amount'] = parent_amount
    if parent_target.get('read_concern'):
        candidate_target['read_concern'] = parent_target['read_concern']
    if parent_target.get('write_concern'):
        candidate_target['write_concern'] = copy.deepcopy(
            parent_target['write_concern'])
        candidate_target['write_concern_label'] = parent_target.get(
            'write_concern_label', candidate_target.get('write_concern_label'))
    return candidate


def _apply_parameter(candidate, operator_id, rng):
    if operator_id == 'P_AMOUNT':
        amount = rng.choice(AMOUNTS)
        for txn in candidate.get('transactions') or []:
            for op in txn.get('operations') or []:
                op['amount'] = amount
        return {'amount': amount}
    if operator_id == 'P_READ_CONCERN':
        rc = rng.choice(READ_CONCERNS)
        for txn in candidate.get('transactions') or []:
            txn['read_concern'] = rc
        target = (candidate.get('transactions') or [{}])[0]
        target['read_concern'] = rc
        return {'read_concern': rc}
    if operator_id == 'P_WRITE_CONCERN':
        label = rng.choice(WRITE_CONCERN_LABELS)
        wc = {'w': 'majority'} if label == 'majority' else {'w': 1}
        for txn in candidate.get('transactions') or []:
            txn['write_concern'] = copy.deepcopy(wc)
            txn['write_concern_label'] = label
        return {'write_concern': label}
    raise ValueError('unknown parameter operator ' + operator_id)


def apply_mutation(parent, operator_id, rng, new_seed_id):
    """Return a mutated seed spec.  RNG is used only for the mutation itself."""
    if operator_id in W_OPERATORS:
        candidate = copy.deepcopy(w_operator_specs()[operator_id])
        candidate = _apply_w_parameters(candidate, parent)
        mutation_parameters = {
            'parent_target_amount': (
                ((parent.get('transactions') or [{}])[0].get('operations')
                 or [{}])[0].get('amount')),
            'parent_target_read_concern': (
                (parent.get('transactions') or [{}])[0].get('read_concern')),
            'w_template': operator_id,
        }
        candidate['step4_source'] = 'mutated_W'
    elif operator_id in PARAM_OPERATORS:
        candidate = copy.deepcopy(parent)
        mutation_parameters = _apply_parameter(
            candidate, operator_id, rng)
        candidate['step4_source'] = 'mutated_parameter'
    else:
        raise ValueError('unknown mutation operator ' + str(operator_id))
    candidate['mutant_id'] = new_seed_id
    candidate['seed_id'] = new_seed_id
    candidate['parent_seed_id'] = parent.get('seed_id')
    candidate['mutation_operator'] = operator_id
    candidate['mutation_parameters'] = mutation_parameters
    candidate['generation'] = int(parent.get('generation') or 0) + 1
    candidate['title'] = (
        f"{new_seed_id} parent={parent.get('seed_id')} "
        f"op={operator_id} {parent.get('title', '')}")
    return candidate


def _load_classification():
    if 'classification_map' in _CACHE:
        return _CACHE['classification_map'], _CACHE['observer_ids']
    data = load_json(CLASSIFICATION)
    mapping = {b['feature']: b for b in data['all_branches']}
    observer = {
        (x['feature'] if isinstance(x, dict) else x)
        for x in data['stable_new_observer_reporting_branches']}
    _CACHE['classification_map'] = mapping
    _CACHE['observer_ids'] = observer
    return mapping, observer


def _load_runtime_baseline():
    """Load the precomputed Step 4 baseline/function-map contract.

    Returns None when the contract is absent so local development can still
    fall back to the historical runs/ tree through E.baseline_context().
    """
    if 'runtime_baseline_loaded' in _CACHE:
        return _CACHE.get('runtime_baseline')
    data = None
    if RUNTIME_BASELINE.exists():
        data = load_json(RUNTIME_BASELINE)
        _CACHE['fn_map'] = {
            path: [(int(line), fn) for line, fn in items]
            for path, items in data['function_map'].items()}
        _CACHE['static_initial_code_baseline'] = set(
            data.get('initial_code_baseline') or [])
        _CACHE['historical_core'] = set(data.get('historical_core') or [])
        _CACHE['p74_union_all'] = set(data.get('p74_union_all') or [])
    _CACHE['runtime_baseline_loaded'] = True
    _CACHE['runtime_baseline'] = data
    return data


def _fn_map():
    if 'fn_map' not in _CACHE:
        if _load_runtime_baseline() is None:
            ctx = E.baseline_context()
            _CACHE['fn_map'] = ctx['fn_map_hist']
            _CACHE['historical_core'] = set(ctx['historical_core'])
            _CACHE['p74_union_all'] = set(ctx['p74_union_all'])
    return _CACHE['fn_map']


def branch_is_protocol_core(feature, mapping=None, observer_ids=None,
                            fn_map=None):
    """P7.4_recalc_1 semantic protocol-core classification, observers removed."""
    if feature in set(observer_ids or ()):
        return False
    if mapping is None or observer_ids is None:
        mapping, observer_ids = _load_classification()
    item = mapping.get(feature)
    if item is not None:
        return item.get('semantic_label') == 'protocol_core'
    if fn_map is None:
        fn_map = _fn_map()
    try:
        cls = R.classify_feature(feature, fn_map, {})
    except Exception:  # noqa: BLE001
        return False
    return cls in E.CORE_CLASSES


def initial_code_baseline():
    """Protocol-core branches known from historical + initial V space."""
    if 'code_baseline' in _CACHE:
        return set(_CACHE['code_baseline'])
    if 'static_initial_code_baseline' not in _CACHE:
        _load_runtime_baseline()
    if 'static_initial_code_baseline' in _CACHE:
        baseline = set(_CACHE['static_initial_code_baseline'])
        _CACHE['code_baseline'] = set(baseline)
        return set(baseline)
    mapping, observer = _load_classification()
    fn_map = _fn_map()
    # Get the V/P7.4 Step2 union from the same baseline context.
    baseline = set(_CACHE['historical_core'])
    for feature in _CACHE['p74_union_all']:
        if branch_is_protocol_core(feature, mapping, observer, fn_map):
            baseline.add(feature)
    _CACHE['code_baseline'] = set(baseline)
    return set(baseline)


def initial_state_baseline():
    """Canonical transition keys of the frozen S_hist_prior trajectory."""
    if 'state_baseline' in _CACHE:
        return set(_CACHE['state_baseline'])
    freeze = load_json(FREEZE)
    prior = freeze['protocol_state']['S_hist_prior']['transitions']
    keys = {canonical_transition_key_sorted(t) for t in prior}
    _CACHE['state_baseline'] = set(keys)
    return set(keys)


def protocol_core_branch_ids(branches, mapping=None, observer_ids=None,
                             fn_map=None):
    if mapping is None or observer_ids is None:
        mapping, observer_ids = _load_classification()
    if fn_map is None:
        fn_map = _fn_map()
    return {
        b for b in (branches or [])
        if branch_is_protocol_core(b, mapping, observer_ids, fn_map)}


def state_id(key):
    return json.dumps({
        'from': json.loads(key[0]),
        'to': json.loads(key[1]),
    }, sort_keys=True)


def _state_keys(spec, event, metrics_delta, prior=None):
    target = (spec.get('transactions') or [{}])[0]
    started = int((metrics_delta or {}).get(
        'totalStartedTwoPhaseCommit', 0))
    if target.get('kind') == 'single_shard' or started == 0:
        return set()
    try:
        transitions = compat_trajectory(spec, event)
    except Exception:  # noqa: BLE001
        return set()
    keys = {canonical_transition_key_sorted(t) for t in transitions}
    if prior is not None:
        keys -= set(prior)
    return keys


def canonical_state_ids(spec, event, metrics_delta, prior=None):
    """New role-agnostic canonical 2PC transition IDs (no enhanced view)."""
    return {state_id(k) for k in _state_keys(
        spec, event, metrics_delta, prior=prior)}


def seed_pool_hash():
    payload = json.dumps(initial_seed_pool(), sort_keys=True, default=str)
    return hashlib.sha256(payload.encode()).hexdigest()


def operator_space_hash():
    payload = json.dumps({
        'mutations': list(MUTATION_OPERATORS),
        'w_templates': {
            mid: w_operator_specs()[mid] for mid in W_OPERATORS},
    }, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode()).hexdigest()


def describe_space():
    mapping, observer = _load_classification()
    baseline = initial_code_baseline()
    state_baseline = initial_state_baseline()
    return {
        'initial_pool': 'V01..V24 (P7.4 Step 2 24-cell space)',
        'initial_seed_count': len(initial_seed_pool()),
        'initial_seed_pool_hash': seed_pool_hash(),
        'mutation_operators': list(MUTATION_OPERATORS),
        'w_operators': list(W_OPERATORS),
        'parameter_operators': list(PARAM_OPERATORS),
        'mutation_operator_space_hash': operator_space_hash(),
        'observer_reporting_branch_count': len(observer),
        'observer_reporting_branch_ids': sorted(observer),
        'initial_code_baseline_count': len(baseline),
        'state_baseline_count': len(state_baseline),
    }


if __name__ == '__main__':
    print(json.dumps(describe_space(), indent=2, ensure_ascii=False))
