#!/usr/bin/env python3
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
from p73_multi_state import (make_multi_state, validate_multi_state,
                             multi_transition, multi_transition_key,
                             multi_transition_set, STATE_KEYS,
                             scenario_y_trajectory)


class TestMultiParticipantState(unittest.TestCase):
    def test_make_and_validate_round_trip(self):
        s = make_multi_state('preparing', 'none', 'prepared', 'in_progress',
                             'pending')
        self.assertEqual(set(s), set(STATE_KEYS))
        self.assertEqual(validate_multi_state(s), s)

    def test_state_key_has_exactly_five_components(self):
        s = make_multi_state()
        self.assertEqual(tuple(s.keys()), STATE_KEYS)

    def test_failpoint_name_rejected_in_transition_action(self):
        a = make_multi_state('preparing', 'none', 'prepared', 'prepared',
                             'pending')
        b = make_multi_state('sending_commit', 'commit', 'committed',
                             'prepared', 'pending')
        with self.assertRaises(ValueError):
            multi_transition(a, b, action='hangBeforeWritingDecision')

    def test_mode_prefix_rejected(self):
        with self.assertRaises(ValueError):
            make_multi_state('Y_preparing')

    def test_transition_key_is_state_pair_only(self):
        a = make_multi_state('preparing', 'none', 'prepared', 'prepared',
                             'pending')
        b = make_multi_state('sending_commit', 'commit', 'committed',
                             'prepared', 'unknown')
        t1 = multi_transition(a, b, action='coordinator_failover')
        t2 = multi_transition(a, b, action='different_semantic_label')
        self.assertEqual(multi_transition_key(t1), multi_transition_key(t2))
        self.assertEqual(len(multi_transition_set([t1, t2])), 1)

    def test_compact_commit_abort_trajectory(self):
        s0 = make_multi_state('none', 'none', 'none', 'none', 'pending')
        s1 = make_multi_state('preparing', 'none', 'prepared', 'prepared',
                              'pending')
        s2 = make_multi_state('completed', 'commit', 'committed', 'committed',
                              'committed')
        traj = [multi_transition(s0, s1, action='write_and_prepare'),
                multi_transition(s1, s2, action='commit_complete')]
        keys = multi_transition_set(traj)
        self.assertEqual(len(keys), 2)
        self.assertTrue(all('failpoint' not in k[0].lower() for k in keys))

    def test_invalid_enum_rejected(self):
        with self.assertRaises(ValueError):
            make_multi_state('nonsense')
        with self.assertRaises(ValueError):
            make_multi_state(shard1_state='half_committed')

    def test_recovering_and_prepared_failover_states_valid(self):
        s = make_multi_state('recovering', 'none', 'prepared',
                             'prepared_failover', 'pending')
        self.assertEqual(s['coord_phase'], 'recovering')
        self.assertEqual(s['shard1_state'], 'prepared_failover')

    def test_2pc3_prepare_failure_never_marks_shard1_prepared(self):
        traj = scenario_y_trajectory('2PC3_participant_prepare_fail_abort', 'pending')
        self.assertEqual(traj[0]['to']['shard0_state'], 'prepared')
        self.assertEqual(traj[0]['to']['shard1_state'], 'in_progress')
        self.assertEqual(traj[1]['from']['shard1_state'], 'in_progress')
        self.assertEqual(traj[1]['to']['shard1_state'], 'in_progress')

    def test_step3_mutant_trajectories_pairwise_distinct_and_m3b_matches_2pc5(self):
        from p73_multi_state import (scenario_m1a_trajectory, scenario_m1b_trajectory,
                                     scenario_m2a_trajectory, scenario_m2b_trajectory,
                                     scenario_m3a_trajectory, scenario_m3b_trajectory)
        sets = {
            'M1a': multi_transition_set(scenario_m1a_trajectory()),
            'M1b': multi_transition_set(scenario_m1b_trajectory()),
            'M2a': multi_transition_set(scenario_m2a_trajectory()),
            'M2b': multi_transition_set(scenario_m2b_trajectory()),
            'M3a': multi_transition_set(scenario_m3a_trajectory()),
            'M3b': multi_transition_set(scenario_m3b_trajectory()),
        }
        for i, a in enumerate(sets):
            for b in list(sets)[i + 1:]:
                self.assertLess(len(sets[a] & sets[b]) / len(sets[a] | sets[b]), 1.0,
                                f'{a} vs {b}')
        self.assertEqual(sets['M3b'], multi_transition_set(scenario_y_trajectory(
            '2PC5_asymmetric_commit_observer_window')))

    def test_2pc1_to_2pc5_y_trajectories_pairwise_distinct(self):
        ids = [
            '2PC1_coord_failover_before_decision',
            '2PC2_coord_failover_after_commit_decision',
            '2PC3_participant_prepare_fail_abort',
            '2PC4_participant_failover_while_prepared',
            '2PC5_asymmetric_commit_observer_window',
        ]
        sets = {sid: multi_transition_set(scenario_y_trajectory(sid))
                for sid in ids}
        for i in range(len(ids)):
            for j in range(i + 1, len(ids)):
                a, b = sets[ids[i]], sets[ids[j]]
                jac = len(a & b) / len(a | b)
                self.assertLess(jac, 1.0, f'{ids[i]} vs {ids[j]}')


if __name__ == '__main__':
    unittest.main(verbosity=2)
