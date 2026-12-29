#!/usr/bin/env python3
"""P7.4 Step 4a four feedback policies.

Selection is a deterministic function of the scheduler RNG and the observed
feedback counters only.  No method receives elapsed time, remaining budget or
any horizon value; prefix equivalence between a 2h and a 5h run therefore
holds by construction.
"""
from __future__ import annotations

import copy
import random

import p74_step4a_seedspace as S

POLICIES = ('random', 'code_only', 'state_only', 'dual_feedback')


class Step4Scheduler:
    def __init__(self, policy, seed, initial_seeds=None):
        if policy not in POLICIES:
            raise ValueError('unknown policy ' + str(policy))
        self.policy = policy
        self.seed = int(seed)
        self.rng = random.Random(self.seed)
        self.initial_seeds = (
            copy.deepcopy(initial_seeds) if initial_seeds is not None
            else S.initial_seed_pool())
        self.seeds = copy.deepcopy(self.initial_seeds)
        self.seed_stats = {
            s['seed_id']: {'selected': 0, 'code': 0, 'state': 0}
            for s in self.seeds}
        self.operator_stats = {
            op: {'selected': 0, 'code': 0, 'state': 0}
            for op in S.MUTATION_OPERATORS}
        self.iter = 0

    # --- selection -----------------------------------------------------
    def _weights(self, ids, stats_map):
        if self.policy == 'random':
            return [1.0 for _ in ids]
        weights = []
        for item_id in ids:
            st = stats_map.get(item_id, {'selected': 0, 'code': 0, 'state': 0})
            if self.policy == 'code_only':
                reward = st.get('code', 0)
            elif self.policy == 'state_only':
                reward = st.get('state', 0)
            else:
                reward = st.get('code', 0) + st.get('state', 0)
            weights.append((1.0 + reward) / (1.0 + st.get('selected', 0)))
        return weights

    def choose(self):
        """Return the next action without looking at time or budget."""
        parent = self.rng.choices(
            self.seeds, weights=self._weights(
                [s['seed_id'] for s in self.seeds], self.seed_stats), k=1)[0]
        operator = self.rng.choices(
            list(S.MUTATION_OPERATORS),
            weights=self._weights(
                list(S.MUTATION_OPERATORS), self.operator_stats), k=1)[0]
        iteration = self.iter + 1
        candidate_id = f"S{iteration:05d}_{operator}_{parent['seed_id']}"
        candidate = S.apply_mutation(
            parent, operator, self.rng, candidate_id)
        return {
            'iter_idx': iteration,
            'policy': self.policy,
            'parent_seed_id': parent['seed_id'],
            'mutation_operator': operator,
            'seed_id': candidate_id,
            'candidate': candidate,
        }

    # --- feedback ------------------------------------------------------
    def observe(self, action, new_code_count, new_state_count, valid,
                anomalies=None):
        """Update feedback counters; add valid candidates to the seed pool."""
        parent_id = action['parent_seed_id']
        op = action['mutation_operator']
        st = self.seed_stats.setdefault(
            parent_id, {'selected': 0, 'code': 0, 'state': 0})
        st['selected'] += 1
        st['code'] += int(new_code_count or 0)
        st['state'] += int(new_state_count or 0)
        opst = self.operator_stats.setdefault(
            op, {'selected': 0, 'code': 0, 'state': 0})
        opst['selected'] += 1
        opst['code'] += int(new_code_count or 0)
        opst['state'] += int(new_state_count or 0)
        self.iter += 1
        if valid:
            candidate = copy.deepcopy(action['candidate'])
            self.seeds.append(candidate)
            self.seed_stats.setdefault(
                candidate['seed_id'],
                {'selected': 0, 'code': 0, 'state': 0})
        return {
            'iter_idx': self.iter,
            'parent_seed_id': parent_id,
            'mutation_operator': op,
            'new_code': int(new_code_count or 0),
            'new_state': int(new_state_count or 0),
            'valid': bool(valid),
        }

    def describe(self):
        return {
            'policy': self.policy,
            'rng_seed': self.seed,
            'iterations': self.iter,
            'seed_pool_size': len(self.seeds),
            'initial_seed_pool_hash': S.seed_pool_hash(),
            'mutation_operator_space_hash': S.operator_space_hash(),
            'operator_stats': copy.deepcopy(self.operator_stats),
        }
