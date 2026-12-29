#!/usr/bin/env python3
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
from p7_history_oracle import (make_txn_history_entry, validate_txn_history_entry,
                               reference_model_reachable, oracle_o4_atomicity,
                               oracle_o5_conservation, oracle_o_ref_model,
                               oracle_o_history)

INITIAL = {'A': 100, 'B': 100, 'C': 100}
FINAL_AB = {'A': 70, 'B': 130, 'C': 100}


def txn(txn_id='T1', from_acct='A', to_acct='B', amount=30,
        outcome='committed', resolution=None, snapshots=None, txn_number=1,
        operations=None):
    if operations is None:
        operations = [{'op': 'update', 'acct': from_acct, 'delta': -amount},
                      {'op': 'update', 'acct': to_acct, 'delta': amount}]
    return make_txn_history_entry(
        txn_id=txn_id, lsid_uuid='lsid-1', txnNumber=txn_number,
        from_acct=from_acct, to_acct=to_acct, amount=amount,
        operations=operations,
        commit_outcome=outcome, resolution=resolution,
        observer_snapshots=snapshots or [])


def snapshot(balances, read_concern='snapshot', label='obs'):
    return {'label': label, 'read_concern': read_concern, 'balances': balances}


class TestP72Schema(unittest.TestCase):
    def test_txn_history_schema_and_validation(self):
        t = txn()
        validate_txn_history_entry(t)
        self.assertEqual(t['txnNumber'], 1)
        with self.assertRaises(ValueError):
            txn(outcome='maybe')

    def test_reference_model_unknown_enumeration(self):
        t = txn(outcome='unknown')
        model = reference_model_reachable(INITIAL, [t], use_resolution=False)
        self.assertEqual(len(model['reachable_vectors']), 2)
        model2 = reference_model_reachable(INITIAL, [t], use_resolution=True)
        # No resolution: unknown remains unconstrained even with use_resolution.
        self.assertEqual(len(model2['reachable_vectors']), 2)


class TestP72NegativeSamples(unittest.TestCase):
    def test_neg1_o4_partial_debit_only(self):
        t = txn()  # committed A->B 30
        final = {'A': 70, 'B': 100, 'C': 100}  # debit only
        r = oracle_o4_atomicity(INITIAL, final, [t])
        self.assertFalse(r['ok'])
        self.assertEqual(r['oracle'], 'O4')

    def test_neg2_o4_aborted_residual(self):
        t = txn(outcome='aborted')
        final = FINAL_AB  # aborted but A/B changed
        r = oracle_o4_atomicity(INITIAL, final, [t])
        self.assertFalse(r['ok'])
        self.assertTrue(any('reachable' in m for m in r['violations']))

    def test_neg3_o5_total_not_conserved(self):
        for final in ({'A': 110, 'B': 100, 'C': 100},
                      {'A': 90, 'B': 100, 'C': 100}):
            r = oracle_o5_conservation(INITIAL, final, [])
            self.assertFalse(r['ok'])
            self.assertEqual(r['oracle'], 'O5')

    def test_neg4_reference_model_wrong_target_and_wrong_amount(self):
        t = txn()  # expected A->B 30
        # Total conserved, but A->C 30 (wrong target).
        r1 = oracle_o_ref_model(INITIAL, {'A': 70, 'B': 100, 'C': 130}, [t])
        self.assertFalse(r1['ok'])
        self.assertTrue(oracle_o5_conservation(
            INITIAL, {'A': 70, 'B': 100, 'C': 130}, [])['ok'])
        # Total conserved, but amount 20 instead of 30.
        r2 = oracle_o_ref_model(INITIAL, {'A': 80, 'B': 120, 'C': 100}, [t])
        self.assertFalse(r2['ok'])
        self.assertTrue(oracle_o5_conservation(
            INITIAL, {'A': 80, 'B': 120, 'C': 100}, [])['ok'])

    def test_neg5_history_committed_without_effect(self):
        t = txn(outcome='committed')
        r = oracle_o_history(INITIAL, {'A': 100, 'B': 100, 'C': 100}, [t])
        self.assertFalse(r['ok'])
        self.assertEqual(r['oracle'], 'O_history')

    def test_neg6_o4_concurrent_dirty_partial_read(self):
        t = txn(snapshots=[snapshot({'A': 70, 'B': 100, 'C': 100})])
        r = oracle_o4_atomicity(INITIAL, FINAL_AB, [t])
        self.assertFalse(r['ok'])
        self.assertTrue(any('partial/non-atomic' in m for m in r['violations']))

    def test_neg7_o_history_abort_retry_must_be_251_with_message(self):
        bad_code = txn(outcome='unknown', resolution='aborted',
                       operations=[{'command': 'abortTransaction(retry_same_identity)',
                                    'client_result': 'failure', 'error_code': 250,
                                    'error_name': 'OtherError',
                                    'reply_summary': {'exception': 'has been aborted'}}])
        r = oracle_o_history(INITIAL, INITIAL, [bad_code])
        self.assertFalse(r['ok'])
        self.assertTrue(any('expected 251' in m for m in r['violations']))
        missing_msg = txn(outcome='unknown', resolution='aborted',
                          operations=[{'command': 'abortTransaction(retry_same_identity)',
                                       'client_result': 'failure', 'error_code': 251,
                                       'error_name': 'NoSuchTransaction',
                                       'reply_summary': {'exception': 'other message'}}])
        r2 = oracle_o_history(INITIAL, INITIAL, [missing_msg])
        self.assertFalse(r2['ok'])
        self.assertTrue(any('has been aborted' in m for m in r2['violations']))


class TestP72PositiveSamples(unittest.TestCase):
    def test_pos1_committed_and_explicit_aborted_mix(self):
        t1 = txn(txn_id='T1', outcome='committed')
        t2 = txn(txn_id='T2', from_acct='A', to_acct='C', amount=40,
                 outcome='aborted', txn_number=2)
        snaps = [snapshot({'A': 100, 'B': 100, 'C': 100}, label='before'),
                 snapshot(FINAL_AB, 'majority', label='after')]
        for fn in (oracle_o4_atomicity, oracle_o5_conservation,
                   oracle_o_ref_model, oracle_o_history):
            r = fn(INITIAL, FINAL_AB, [t1, t2], snaps)
            self.assertTrue(r['ok'], f"{fn.__name__}: {r['violations']}")

    def test_pos2_unknown_committed_after_idempotent_retry(self):
        t = txn(outcome='unknown', resolution='committed')
        for fn in (oracle_o4_atomicity, oracle_o5_conservation,
                   oracle_o_ref_model, oracle_o_history):
            r = fn(INITIAL, FINAL_AB, [t], [])
            self.assertTrue(r['ok'], f"{fn.__name__}: {r['violations']}")

    def test_pos3_unknown_aborted_after_idempotent_retry(self):
        t = txn(outcome='unknown', resolution='aborted')
        for fn in (oracle_o4_atomicity, oracle_o5_conservation,
                   oracle_o_ref_model, oracle_o_history):
            r = fn(INITIAL, INITIAL, [t], [])
            self.assertTrue(r['ok'], f"{fn.__name__}: {r['violations']}")

    def test_pos4_abort_retry_251_with_aborted_message(self):
        t = txn(outcome='unknown', resolution='aborted',
                operations=[{'command': 'abortTransaction(retry_same_identity)',
                             'client_result': 'failure', 'error_code': 251,
                             'error_name': 'NoSuchTransaction',
                             'reply_summary': {'exception': 'Transaction has been aborted.'}}])
        r = oracle_o_history(INITIAL, INITIAL, [t])
        self.assertTrue(r['ok'], r['violations'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
