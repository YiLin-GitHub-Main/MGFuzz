#!/usr/bin/env python3
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
from p7_history_oracle import make_txn_history_entry
from p73_sharded_oracle import (oracle_cross_shard_snapshot_observer,
                                oracle_non_tx_local_observer,
                                oracle_sharded_history, oracle_o1_sharded)

INITIAL = {'A': 100, 'B': 100, 'C': 100}
FINAL_AB = {'A': 70, 'B': 130, 'C': 100}


def txn(txn_id='T1', from_acct='A', to_acct='B', amount=30,
        outcome='committed', resolution=None, txn_number=1):
    return make_txn_history_entry(
        txn_id=txn_id, lsid_uuid='lsid-sharded', txnNumber=txn_number,
        from_acct=from_acct, to_acct=to_acct, amount=amount,
        operations=[{'op': 'update', 'acct': from_acct, 'delta': -amount},
                    {'op': 'update', 'acct': to_acct, 'delta': amount}],
        commit_outcome=outcome, resolution=resolution,
        observer_snapshots=[])


class TestShardedObservers(unittest.TestCase):
    def test_positive_non_tx_local_transient_then_converges(self):
        # During the commit window a non-transaction local read may see the
        # debit on one shard before the credit is visible on the other.
        snaps = [
            {'phase': 'during_commit_window', 'read_concern': 'local',
             'balances': {'A': 70, 'B': 100, 'C': 100}},
            {'phase': 'after_convergence', 'read_concern': 'local',
             'balances': FINAL_AB},
        ]
        r = oracle_non_tx_local_observer(INITIAL, FINAL_AB, [txn()], snaps)
        self.assertTrue(r['ok'], r['violations'])

    def test_positive_cross_shard_snapshot_consistent(self):
        snapshots = [
            {'phase': 'before', 'read_concern': 'snapshot', 'balances': INITIAL},
            {'phase': 'after', 'read_concern': 'snapshot', 'balances': FINAL_AB},
        ]
        r = oracle_cross_shard_snapshot_observer(INITIAL, FINAL_AB, [txn()],
                                                 snapshots)
        self.assertTrue(r['ok'], r['violations'])

    def test_negative_cross_shard_snapshot_partial(self):
        snapshots = [
            {'phase': 'during', 'read_concern': 'snapshot',
             'balances': {'A': 70, 'B': 100, 'C': 100}},
        ]
        r = oracle_cross_shard_snapshot_observer(INITIAL, FINAL_AB, [txn()],
                                                 snapshots)
        self.assertFalse(r['ok'])

    def test_negative_final_half_commit(self):
        r = oracle_sharded_history(
            INITIAL, {'A': 70, 'B': 100, 'C': 100}, [txn()],
            cross_shard_snapshots=[], local_snapshots=[])
        self.assertFalse(r['ok'])

    def test_negative_aborted_residual(self):
        r = oracle_sharded_history(
            INITIAL, FINAL_AB, [txn(outcome='aborted')],
            cross_shard_snapshots=[], local_snapshots=[])
        self.assertFalse(r['ok'])

    def test_negative_total_conserved_wrong_target(self):
        r = oracle_sharded_history(
            INITIAL, {'A': 70, 'B': 100, 'C': 130}, [txn()],
            cross_shard_snapshots=[], local_snapshots=[])
        self.assertFalse(r['ok'])

    def test_positive_o1_all_three_nodes_agree(self):
        s0 = [{'A': 70}, {'A': 70}, {'A': 70}]
        s1 = [{'B': 130, 'C': 100}, {'B': 130, 'C': 100},
              {'B': 130, 'C': 100}]
        r = oracle_o1_sharded(s0, s1, {'A': 70, 'B': 130, 'C': 100})
        self.assertTrue(r['ok'], r['violations'])

    def test_negative_o1_one_node_disagrees(self):
        s0 = [{'A': 70}, {'A': 100}, {'A': 70}]
        s1 = [{'B': 130, 'C': 100}, {'B': 130, 'C': 100},
              {'B': 130, 'C': 100}]
        r = oracle_o1_sharded(s0, s1, {'A': 70, 'B': 130, 'C': 100})
        self.assertFalse(r['ok'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
