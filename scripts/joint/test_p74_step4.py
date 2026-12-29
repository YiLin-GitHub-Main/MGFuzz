#!/usr/bin/env python3
"""P7.4 Step 4a preparation, cold-start smoke, policies and aggregate tests."""
from __future__ import annotations

import inspect
import json
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
sys.path.insert(0, str(ROOT / 'scripts'))

import p74_step4a_seedspace as S  # noqa: E402
import p74_step4a_policies as P  # noqa: E402
import p74_step4a_analysis as A  # noqa: E402

PREP = ROOT / 'runs/p74_step4a_prep'
SMOKE = PREP / 'smoke'
DRYRUN = PREP / 'orchestrator_dryrun'
OPS = ('W04', 'W05', 'W06', 'W08')


def load(p):
    return json.loads(Path(p).read_text())


def jsonl(p):
    return [json.loads(x) for x in Path(p).read_text().splitlines() if x.strip()]


class TestSeedSpace(unittest.TestCase):
    def test_initial_pool_and_operator_space(self):
        pool = S.initial_seed_pool()
        self.assertEqual(len(pool), 24)
        self.assertEqual([x['seed_id'] for x in pool],
                         [f'V{i:02d}' for i in range(1, 25)])
        ops = S.mutation_operator_ids()
        self.assertEqual(ops[:8], [f'W{i:02d}' for i in range(1, 9)])
        self.assertEqual(ops[8:], ['P_AMOUNT', 'P_READ_CONCERN',
                                   'P_WRITE_CONCERN'])
        self.assertEqual(len(S.describe_space()['observer_reporting_branch_ids']),
                         15)
        self.assertEqual(len(S.initial_state_baseline()), 23)

    def test_w_mutation_uses_parent_parameters(self):
        import random
        parent = S.initial_seed_pool()[0]
        parent['transactions'][0]['operations'][0]['amount'] = 77
        parent['transactions'][0]['read_concern'] = 'snapshot'
        cand = S.apply_mutation(parent, 'W04', random.Random(1), 'S_test')
        self.assertEqual(cand['mutant_id'], 'S_test')
        self.assertEqual(cand['parent_seed_id'], parent['seed_id'])
        self.assertEqual(cand['mutation_operator'], 'W04')
        self.assertEqual(cand['transactions'][0]['operations'][0]['amount'], 77)
        self.assertEqual(cand['transactions'][0]['read_concern'], 'snapshot')
        self.assertEqual(cand['fault_plan']['recipe'],
                         S.w_operator_specs()['W04']['fault_plan']['recipe'])

    def test_parameter_mutation_changes_parameters_only(self):
        import random
        parent = S.initial_seed_pool()[0]
        cand = S.apply_mutation(parent, 'P_AMOUNT', random.Random(2), 'S_p')
        amounts = {op['amount'] for txn in cand['transactions']
                   for op in txn['operations']}
        self.assertEqual(len(amounts), 1)
        self.assertIn(next(iter(amounts)), S.AMOUNTS)
        self.assertEqual(cand['fault_plan'], parent['fault_plan'])

    def test_observer_reporting_removed_from_code_reward(self):
        space = S.describe_space()
        observer = set(space['observer_reporting_branch_ids'])
        self.assertEqual(len(observer), 15)
        gate = set(load(ROOT / 'runs/p74_step2b/coverage_eval.json')[
            'variants']['protocol_core_step2b']['stable_branches'])
        sample_gate = sorted(gate)[0]
        selected = S.protocol_core_branch_ids(observer | {sample_gate})
        self.assertEqual(selected, {sample_gate})

    def test_single_shard_non_2pc_and_server_observed_never_reward_states(self):
        prior = S.initial_state_baseline()
        spec = {'transactions': [{'kind': 'single_shard'}],
                'fault_plan': {'recipe': 'single_shard_commit_block'}}
        self.assertEqual(S.canonical_state_ids(
            spec, {}, {'totalStartedTwoPhaseCommit': 0}, prior=prior), set())
        # Adding server_observed_v1 fields must not change the compatibility
        # reward for a real W04 event.
        spec_w = S.w_operator_specs()['W04']
        ev = load(SMOKE / 'runs/W04/initial/event.json')
        base = S.canonical_state_ids(
            spec_w, ev.get('event') or {}, ev.get('metrics_delta') or {},
            prior=prior)
        modified = json.loads(json.dumps(ev.get('event') or {}))
        modified['server_observed_v1'] = {
            'coordinator_doc_state': 'present_commit',
            'participant_state_multiset': ['prepared', 'prepared']}
        self.assertEqual(S.canonical_state_ids(
            spec_w, modified, ev.get('metrics_delta') or {},
            prior=prior), base)


class TestPolicies(unittest.TestCase):
    def test_shared_initial_pool_and_xors(self):
        h = S.seed_pool_hash()
        for policy in P.POLICIES:
            sched = P.Step4Scheduler(policy, 7441)
            self.assertEqual(sched.describe()['initial_seed_pool_hash'], h)
            self.assertEqual(len(sched.initial_seeds), 24)

    def _sequence(self, policy, seed, n, feedback):
        sched = P.Step4Scheduler(policy, seed)
        actions = []
        for i in range(n):
            action = sched.choose()
            actions.append(action['seed_id'])
            sched.observe(action, feedback[i][0], feedback[i][1], True)
        return actions

    def test_horizon_agnostic_same_prefix(self):
        # The scheduler has no budget/time argument; the same RNG and feedback
        # therefore produce the same prefix for a 2h or 5h horizon.
        sig = inspect.signature(P.Step4Scheduler.choose)
        self.assertEqual(list(sig.parameters), ['self'])
        feedback = [(3, 1), (0, 0)]
        a_2h = self._sequence('dual_feedback', 7441, 2, feedback)
        a_5h = self._sequence('dual_feedback', 7441, 2, feedback)
        self.assertEqual(a_2h, a_5h)
        for policy in P.POLICIES:
            self.assertEqual(
                self._sequence(policy, 7441, 2, feedback),
                self._sequence(policy, 7441, 2, feedback))

    def test_feedback_updates_candidate_pool(self):
        sched = P.Step4Scheduler('dual_feedback', 7441)
        before = len(sched.seeds)
        action = sched.choose()
        sched.observe(action, 13, 2, True)
        self.assertEqual(len(sched.seeds), before + 1)
        self.assertEqual(sched.operator_stats[action['mutation_operator']][
            'code'], 13)
        self.assertEqual(sched.operator_stats[action['mutation_operator']][
            'state'], 2)

    def test_code_and_dual_weights_follow_feedback(self):
        code = P.Step4Scheduler('code_only', 7441)
        state = P.Step4Scheduler('state_only', 7441)
        dual = P.Step4Scheduler('dual_feedback', 7441)
        action = code.choose()
        pid = action['parent_seed_id']
        for sched in (code, state, dual):
            sched.observe(action, 10, 0, True)
        # code and dual reward the code gain; state only ignores it.
        self.assertGreater(
            code._weights([pid], {
                pid: {'selected': 1, 'code': 10, 'state': 0}})[0], 1.0)
        self.assertEqual(
            state._weights([pid], {
                pid: {'selected': 1, 'code': 10, 'state': 0}})[0],
            state._weights([pid], {
                pid: {'selected': 1, 'code': 0, 'state': 0}})[0])
        self.assertGreater(
            dual._weights([pid], {
                pid: {'selected': 1, 'code': 10, 'state': 0}})[0], 1.0)


class TestShadowAndAUC(unittest.TestCase):
    def test_three_zero_windows_trigger(self):
        events = [
            {'iter_idx': 1, 't_end_sec': 100, 'valid': True,
             'new_strict_protocol_core_branches': 1,
             'new_canonical_2pc_states': 0},
            {'iter_idx': 2, 't_end_sec': 1900, 'valid': True,
             'new_strict_protocol_core_branches': 0,
             'new_canonical_2pc_states': 0},
            {'iter_idx': 3, 't_end_sec': 3700, 'valid': True,
             'new_strict_protocol_core_branches': 0,
             'new_canonical_2pc_states': 0},
            {'iter_idx': 4, 't_end_sec': 5500, 'valid': True,
             'new_strict_protocol_core_branches': 0,
             'new_canonical_2pc_states': 0},
        ]
        shadow = A.shadow_early_stop(events, 7200)
        self.assertTrue(shadow['triggered'])
        self.assertEqual(shadow['triggered_at_sec'], 7200)

    def test_anomaly_window_not_saturation(self):
        events = [
            {'iter_idx': 1, 't_end_sec': 100, 'valid': True,
             'new_strict_protocol_core_branches': 1,
             'new_canonical_2pc_states': 0},
            {'iter_idx': 2, 't_end_sec': 1900, 'valid': False,
             'anomalies': ['invalid'], 'new_strict_protocol_core_branches': 0,
             'new_canonical_2pc_states': 0},
            {'iter_idx': 3, 't_end_sec': 3700, 'valid': True,
             'new_strict_protocol_core_branches': 0,
             'new_canonical_2pc_states': 0},
            {'iter_idx': 4, 't_end_sec': 5500, 'valid': True,
             'new_strict_protocol_core_branches': 0,
             'new_canonical_2pc_states': 0},
        ]
        shadow = A.shadow_early_stop(events, 7200)
        self.assertFalse(shadow['triggered'])
        self.assertEqual(shadow['anomaly_event_count'], 1)
        self.assertTrue(shadow['windows'][1]['anomaly_window'])

    def test_stepwise_auc_truncates_budget_and_aborted(self):
        events = [
            {'iter_idx': 1, 't_end_sec': 100, 'new_count': 5},
            {'iter_idx': 2, 't_end_sec': 200, 'new_count': 5},
            {'iter_idx': 3, 't_end_sec': 2000, 'new_count': 5},
        ]
        normal = A.stepwise_auc(events, 1000)
        self.assertEqual(normal['auc'], 8500.0)
        self.assertEqual(normal['event_count'], 2)
        aborted = A.stepwise_auc(events, 1000, aborted=True)
        self.assertEqual(aborted['horizon_sec'], 200.0)
        self.assertEqual(aborted['auc'], 500.0)


class TestStep4aArtifacts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.smoke = load(SMOKE / 'smoke_eval.json')
        cls.smoke_cov = load(SMOKE / 'coverage_eval.json')
        cls.smoke_protocol = load(SMOKE / 'protocol_state_eval.json')
        cls.smoke_session = load(SMOKE / 'session.json')
        cls.dryrun_events = jsonl(DRYRUN / 'events.jsonl')
        cls.dryrun_meta = load(DRYRUN / 'run_metadata.json')
        cls.aggregate = load(DRYRUN / 'aggregate/aggregate_summary.json')
        cls.ablation = load(DRYRUN / 'aggregate/ablation_2h.json')
        cls.schema = load(PREP / 'schema_fix/schema_fix.json')
        cls.schema_cov = load(PREP / 'schema_fix/coverage_eval.json')
        cls.queue = load(PREP / 'formal_queue_19h.json')
        cls.prep = load(PREP / 'prep_summary.json')

    def test_smoke_equivalence_17_and_4(self):
        self.assertTrue(self.smoke['passes_smoke'])
        self.assertEqual(self.smoke['valid_rounds'], 4)
        self.assertEqual(self.smoke['oracle_errors'], 0)
        self.assertEqual(self.smoke['server_capture_errors'], 0)
        self.assertEqual(self.smoke['gate_observed'], 17)
        self.assertEqual(self.smoke['compatibility_observed'], 4)
        self.assertEqual(self.smoke['per_operator']['W04']['gate_observed'], 0)
        self.assertEqual(self.smoke['per_operator']['W05']['gate_observed'], 13)
        self.assertEqual(self.smoke['per_operator']['W06']['gate_observed'], 13)
        self.assertEqual(self.smoke['per_operator']['W08']['gate_observed'], 4)
        self.assertTrue(self.smoke['checks']['unreviewed_zero'])
        self.assertTrue(self.smoke['checks']['lifecycle_or_fortest_hits_empty'])
        self.assertEqual(self.smoke_cov['gate_metrics'][
            'compatibility_canonical_stable_new'], 4)
        self.assertEqual(self.smoke_cov['compatibility_canonical_stable_new'], 4)
        self.assertEqual(self.smoke_protocol['compatibility'][
            'stable_new_canonical_count'], 4)

    def test_smoke_timing_and_cold_cleanup(self):
        for key in ('mean_total_seconds', 'mean_start_seconds',
                    'mean_setup_seconds', 'mean_scenario_seconds',
                    'mean_coverage_seconds', 'mean_stop_seconds',
                    'mean_cleanup_seconds'):
            self.assertGreater(self.smoke_session[key], 0)
        for mid in OPS:
            ev = load(SMOKE / 'runs' / mid / 'initial' / 'event.json')
            self.assertTrue(ev['cold_start'])
            self.assertFalse(ev['cluster_reused'])
            self.assertFalse(ev['warm_reuse'])
            self.assertTrue(ev['topology_removed'])
            self.assertEqual(ev['server_capture_error_count'], 0)
            self.assertTrue(ev['coverage_export']['parallel_roles'])
            self.assertEqual(ev['coverage_export']['target_file_count'], 54)
            self.assertTrue(ev['event']['failpoint_wait_fix']['strategy'] ==
                            'activation_count_plus_required_hits')

    def test_dryrun_events_real_time_and_feedback(self):
        self.assertEqual(len(self.dryrun_events), 2)
        self.assertEqual(self.dryrun_meta['max_iters'], 2)
        self.assertEqual(self.dryrun_meta['completed_iters'], 2)
        self.assertTrue(self.dryrun_meta['horizon_agnostic_scheduler'])
        self.assertFalse(self.dryrun_meta['cluster_reused'])
        self.assertFalse(self.dryrun_meta['warm_reuse'])
        for ev in self.dryrun_events:
            for key in ('iter_idx', 't_start_sec', 't_end_sec',
                        'duration_sec', 'parent_seed_id',
                        'mutation_operator', 'seed_id', 'valid', 'oracle_ok',
                        'anomalies',
                        'new_strict_protocol_core_branches',
                        'cumulative_new_strict_protocol_core_branches',
                        'new_canonical_2pc_states',
                        'cumulative_new_canonical_2pc_states',
                        'new_strict_protocol_core_branch_ids',
                        'new_canonical_2pc_state_ids'):
                self.assertIn(key, ev)
            self.assertTrue(ev['valid'])
            self.assertTrue(ev['cold_start'])
            self.assertFalse(ev['cluster_reused'])
            self.assertEqual(ev['anomalies'], [])
        self.assertGreater(self.dryrun_meta['scheduler']['iterations'], 0)

    def test_aggregate_json_csv_plots(self):
        for name in ('ablation_2h.json', 'ablation_2h.csv',
                     'main_5h_trajectory.json', 'main_5h_trajectory.csv',
                     'shadow_early_stop_analysis.json',
                     'aggregate_summary.json'):
            self.assertTrue((DRYRUN / 'aggregate' / name).exists(), name)
        for name in ('trajectories.png', 'trajectories.svg',
                     'ablation_2h.png', 'ablation_2h.svg',
                     'shadow_early_stop.png', 'shadow_early_stop.svg'):
            self.assertTrue((DRYRUN / 'aggregate/plots' / name).exists(), name)
        self.assertIsNone(self.ablation['p_values'])
        self.assertEqual(self.ablation['n_per_group'], 2)
        self.assertIn('t_end_sec <= budget_sec', self.ablation['auc_rule'])
        self.assertFalse(self.ablation['groups']['random']['complete'])
        self.assertFalse(self.aggregate['main_5h_available'])
        self.assertFalse(self.queue['started'])
        # The dry-run is 2 iterations, not a 2h/5h formal campaign.
        self.assertLess(self.dryrun_meta['elapsed_sec'], 7200)
        # The approved Step 4b run creates runs/p74_step4_main; Step 4a
        # prep artifacts remain isolated in runs/p74_step4a_prep/ and this
        # test must not depend on that production directory being absent.

    def test_schema_fix_non_null_consistency(self):
        self.assertTrue(self.schema['top_level_non_null'])
        self.assertTrue(self.schema['gate_metrics_non_null'])
        self.assertTrue(self.schema['top_level_equals_protocol'])
        self.assertTrue(self.schema['gate_metrics_equals_top_level'])
        self.assertEqual(self.schema['value'], 4)
        self.assertEqual(self.schema_cov['gate_metrics'][
            'compatibility_canonical_stable_new'], 4)
        self.assertEqual(self.schema_cov[
            'compatibility_canonical_stable_new'], 4)

    def test_formal_queue_19h_not_started(self):
        self.assertEqual(self.queue['total_budget_seconds'], 68400)
        self.assertEqual(self.queue['total_budget_hours'], 19.0)
        seq = self.queue['sequence']
        self.assertEqual(len(seq), 8)
        self.assertEqual(seq[0]['policy'], 'dual_feedback')
        self.assertEqual(seq[0]['seed'], 7441)
        self.assertEqual(seq[0]['budget_sec'], 18000)
        self.assertEqual([x['seed'] for x in seq],
                         [7441, 7442, 7443, 7444, 7445, 7446, 7447, 7448])
        self.assertEqual([x['budget_sec'] for x in seq],
                         [18000, 7200, 7200, 7200, 7200, 7200, 7200, 7200])
        self.assertFalse(self.queue['started'])
        self.assertIn('--queue', self.queue['one_click_command'])

    def test_prep_summary_and_report(self):
        self.assertTrue(self.prep['prep_gate'])
        self.assertFalse(self.prep['main_experiment_started'])
        self.assertFalse(self.prep['formal_queue_started'])
        self.assertTrue(self.prep['smoke_passes'])
        self.assertTrue(self.prep['schema_fix_passes'])
        self.assertTrue((ROOT / 'reports/P7.4_step4a_prep_audit.md').exists())
        report = (ROOT / 'reports/P7.4_step4a_prep_audit.md').read_text()
        self.assertIn('P7.4 Step 4a', report)
        self.assertIn('19', report)

    def test_no_profiles_or_process_residual(self):
        residual = [str(p) for p in PREP.rglob('*')
                    if p.is_file() and p.name.endswith(
                        ('.profraw', '.profdata', '.lcov'))]
        self.assertEqual(residual, [])
        self.assertTrue(self.smoke_session['all_cold_start'])
        self.assertTrue(self.smoke_session['all_cluster_reused_false'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
