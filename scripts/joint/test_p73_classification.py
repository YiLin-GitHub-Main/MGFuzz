#!/usr/bin/env python3
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
from p73_step1_classification import classify_feature, CLASSES, SRC


def feature(path, line):
    return f'B:{path}:{line}:0:0'


def fn_map(path, line, name):
    return {path: [(line, name)]}


class TestP73Classification(unittest.TestCase):
    def test_all_six_classes_declared(self):
        self.assertEqual(set(CLASSES), {
            'coordinator_core', 'participant_core', 'router_on_shard',
            'shared_recovery', 'aux', 'test_scaffold'})

    def test_coordinator_core(self):
        p = 'db/s/transaction_coordinator.cpp'
        self.assertEqual(classify_feature(
            feature(p, 477), fn_map(p, 477,
            'mongo::TransactionCoordinator::runCommit'), {}), 'coordinator_core')

    def test_participant_core(self):
        p = 'db/transaction/transaction_participant.cpp'
        self.assertEqual(classify_feature(
            feature(p, 100), fn_map(p, 100,
            'mongo::TransactionParticipant::Participant::prepareTransaction'), {}),
            'participant_core')

    def test_router_on_shard(self):
        p = 's/transaction_router.cpp'
        self.assertEqual(classify_feature(
            feature(p, 1), fn_map(p, 1, 'mongo::TransactionRouter::commitTransaction'), {}),
            'router_on_shard')

    def test_router_command_on_shard(self):
        p = 'db/s/cluster_commit_transaction_cmd_d.cpp'
        self.assertEqual(classify_feature(
            feature(p, 30), fn_map(p, 30, 'ClusterCommitTransactionCmdD'), {}),
            'router_on_shard')

    def test_shared_recovery(self):
        p = 'db/s/transaction_coordinator.cpp'
        self.assertEqual(classify_feature(
            feature(p, 477), fn_map(p, 477,
            'mongo::TransactionCoordinator::continueCommit'), {}),
            'shared_recovery')

    def test_aux_metrics_observer(self):
        p = 'db/s/transaction_coordinator_metrics_observer.cpp'
        self.assertEqual(classify_feature(
            feature(p, 1), fn_map(p, 1,
            'mongo::TransactionCoordinatorMetricsObserver::onStartStep'), {}), 'aux')

    def test_coordinator_metrics_family_is_aux(self):
        p = 'db/s/server_transaction_coordinators_metrics.cpp'
        self.assertEqual(classify_feature(
            feature(p, 1), fn_map(p, 1,
            'mongo::ServerTransactionCoordinatorsMetrics::updateStats'), {}), 'aux')

    def test_single_coordinator_stats_family_is_aux(self):
        p = 'db/s/single_transaction_coordinator_stats.cpp'
        self.assertEqual(classify_feature(
            feature(p, 1), fn_map(p, 1,
            'mongo::SingleTransactionCoordinatorStats::toBSON'), {}), 'aux')

    @unittest.skipUnless(
        (SRC / 'db/s/transaction_coordinator_util.cpp').exists(),
        'requires upstream MongoDB source context')
    def test_test_scaffold_failpoint_lambda(self):
        p = 'db/s/transaction_coordinator_util.cpp'
        self.assertEqual(classify_feature(
            feature(p, 366), fn_map(p, 366, 'mongo::persistDecisionBlocking::$_0'), {}),
            'test_scaffold')

    def test_router_normal_branch_is_not_test_scaffold(self):
        p = 's/transaction_router_resource_yielder.cpp'
        self.assertEqual(classify_feature(
            feature(p, 53), fn_map(p, 53,
            'mongo::TransactionRouterResourceYielder::unyield'), {}),
            'router_on_shard')

    @unittest.skipUnless(
        (SRC / 's/transaction_router.cpp').exists(),
        'requires upstream MongoDB source context')
    def test_router_normal_and_failpoint_branches(self):
        p = 's/transaction_router_resource_yielder.cpp'
        self.assertEqual(classify_feature(
            feature(p, 55), fn_map(p, 55,
            'mongo::TransactionRouterResourceYielder::unyield'), {}),
            'router_on_shard')
        p2 = 's/transaction_router.cpp'
        self.assertEqual(classify_feature(
            feature(p2, 695), fn_map(p2, 695,
            'mongo::TransactionRouter::commitTransaction'), {}),
            'test_scaffold')

    def test_slow_two_phase_commit_logging_is_aux(self):
        p = 'db/s/transaction_coordinator.cpp'
        self.assertEqual(classify_feature(
            feature(p, 651), fn_map(p, 635,
            'mongo::TransactionCoordinator::_logSlowTwoPhaseCommit'), {}), 'aux')

    def test_slow_transaction_logging_is_aux(self):
        p = 'db/transaction/transaction_participant.cpp'
        self.assertEqual(classify_feature(
            feature(p, 3300), fn_map(p, 3290,
            'mongo::TransactionParticipant::Participant::_logSlowTransaction'), {}),
            'aux')
        p2 = 's/transaction_router.cpp'
        self.assertEqual(classify_feature(
            feature(p2, 2120), fn_map(p2, 2118,
            'mongo::TransactionRouter::Router::_logSlowTransaction'), {}),
            'aux')

    def test_mixed_2pc_command_file(self):
        p = 'db/s/txn_two_phase_commit_cmds.cpp'
        self.assertEqual(classify_feature(
            feature(p, 73), fn_map(p, 73, 'mongo::PrepareTransactionCmd'), {}),
            'participant_core')
        self.assertEqual(classify_feature(
            feature(p, 276), fn_map(p, 276,
            'mongo::CoordinateCommitTransactionCmd'), {}), 'coordinator_core')


if __name__ == '__main__':
    unittest.main(verbosity=2)
