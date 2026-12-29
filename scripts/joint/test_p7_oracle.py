#!/usr/bin/env python3
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
from p7_history_oracle import (make_history_entry, validate_history_entry,
                               make_state, transition, oracle_o1, oracle_o2,
                               oracle_o3, oracle_o_image, oracle_o_neg,
                               oracle_unknown_unretried)


def hist_entry(**overrides):
    base = dict(operation_id='op1', retry_of=None, session_id='lsid',
                txn_number=1, stmt_ids=[0], logical_op='insert',
                invoke_ts=1.0, return_ts=2.0, target_node='node1',
                term_before=1, term_after=1, client_result='success',
                error_code=None, error_name=None, reply_summary={'n': 1},
                effect_doc_ids=['doc1'])
    base.update(overrides)
    return make_history_entry(**base)


class TestSchemaAndState(unittest.TestCase):
    def test_history_roundtrip_and_unknown_enum(self):
        h = hist_entry(client_result='unknown', reply_summary=None)
        self.assertEqual(h['client_result'], 'unknown')
        validate_history_entry(h)
        with self.assertRaises(ValueError):
            hist_entry(client_result='maybe')

    def test_state_abstraction(self):
        s0 = make_state('same_primary', 'none', 'unknown')
        s1 = make_state('stepped_down', 'invalidated_stepup', 'retried_idempotent')
        t = transition(s0, 'stepdown', s1)
        self.assertEqual(t['from']['primary_role_change'], 'same_primary')
        self.assertEqual(t['to']['client_outcome'], 'retried_idempotent')
        with self.assertRaises(ValueError):
            make_state('same_primary', 'none', 'not-a-state')


class TestOracleNegativeSamples(unittest.TestCase):
    def test_o3_duplicate_counter(self):
        r = oracle_o3({'counter': 1}, {'counter': 2}, {'0': 1}, [0])
        self.assertFalse(r['ok'])
        self.assertIn('effect mismatch', r['violations'][0])

    def test_o2_confirmed_success_lost(self):
        history = [hist_entry(client_result='success', effect_doc_ids=['doc-missing'])]
        r = oracle_o2(history, final_doc_ids=[])
        self.assertFalse(r['ok'])
        self.assertEqual(r['oracle'], 'O2')

    def test_unknown_unretried_legal_zero_or_one(self):
        history = [hist_entry(client_result='unknown', effect_doc_ids=[])]
        self.assertTrue(oracle_unknown_unretried(history, 0)['ok'])
        self.assertTrue(oracle_unknown_unretried(history, 1)['ok'])
        self.assertTrue(oracle_o2(history, final_doc_ids=[])['ok'])

    def test_o_image_retry_reply_or_image_mismatch(self):
        images = [{'txnNum': 1, 'imageKind': 'postImage', 'ts': 't',
                   'image': {'_id': 'counter', 'n': 2}}]
        r = oracle_o_image({'_id': 'counter', 'n': 2},
                           {'_id': 'counter', 'n': 1}, images, 1,
                           'postImage', {'_id': 'counter', 'n': 1})
        self.assertFalse(r['ok'])
        self.assertEqual(r['oracle'], 'O_image')

    def test_o_neg_bad_result_or_residual_oplog(self):
        r = oracle_o_neg([{'name': 'multi_update', 'error_name': 'InvalidOptions',
                           'error_code': 2}],
                         {'a': 1}, {'a': 1}, oplog_delta=1)
        self.assertFalse(r['ok'])
        r2 = oracle_o_neg([{'name': 'multi_update', 'error_name': 'InternalError',
                            'error_code': 1}],
                          {'a': 1}, {'a': 1}, oplog_delta=0)
        self.assertFalse(r2['ok'])

    def test_o1_three_node_mismatch(self):
        s = {'27117': {'c': {'uuid': 'u', 'docs_sha256': 'h', 'indexes': []}},
             '27118': {'c': {'uuid': 'u', 'docs_sha256': 'h', 'indexes': []}},
             '27119': {'c': {'uuid': 'u', 'docs_sha256': 'h2', 'indexes': []}}}
        r = oracle_o1(s)
        self.assertFalse(r['ok'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
