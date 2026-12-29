#!/usr/bin/env python3
"""P7.4 Step 2b: direct server-side observation of 2PC state.

The historical P7.4 collector stored the target transaction's coordinator
document and prepared transaction documents, but protocol trajectories were
still derived from the scenario recipe and client outcomes.  This module
collects the actually observable server state at each orchestration stage:

* coordinator documents on the coordinator shard and on the config server;
* ``config.transactions`` participant documents on both shards and config;
* prepared-transaction lock holders/waiters (currentOp + prepared docs);
* per-shard and aggregated ``twoPhaseCommitCoordinator`` metrics;
* failpoint hit counts (recorded by the scenario runner).

Raw observations are deliberately kept separate from the compatibility
canonical state.  The compatibility view remains the frozen 0ed3b17
five-tuple canonical state; the enhanced view is a normalised projection of
these new server fields.
"""
from __future__ import annotations

import json
import time
import uuid
from collections import Counter

from p73_step1_scenarios import (direct_client, jsonable,
                                 two_pc_metrics_by_shard, sum_two_pc)

ROLES = ('config', 'shard0', 'shard1')
SHARDS = ('shard0', 'shard1')


def _primary_port(cluster, role):
    if role == 'config':
        return cluster.config_rs.primary_port()
    if role == 'shard0':
        return cluster.shard0_rs.primary_port()
    if role == 'shard1':
        return cluster.shard1_rs.primary_port()
    raise ValueError('unknown role ' + str(role))


def _uuid_hex(value):
    try:
        if hasattr(value, 'as_uuid'):
            return str(value.as_uuid())
        if isinstance(value, uuid.UUID):
            return str(value)
        if isinstance(value, bytes):
            return str(uuid.UUID(bytes=value))
    except Exception:
        pass
    return str(value)


def _filter_coord_docs(docs, lsid, txn_number):
    out = []
    for doc in docs:
        try:
            if (_uuid_hex(doc['_id']['lsid']['id']) == lsid
                    and int(doc['_id'].get('txnNumber')) == int(txn_number)):
                out.append(jsonable(doc))
        except Exception:
            continue
    return out


def _filter_txn_docs(docs, lsid, txn_number):
    out = []
    for doc in docs:
        try:
            if (_uuid_hex(doc['_id']['id']) == lsid
                    and int(doc.get('txnNum')) == int(txn_number)):
                out.append(jsonable(doc))
        except Exception:
            continue
    return out


def _state(state):
    if not state:
        return 'none'
    state = str(state)
    if state in ('none', 'in_progress', 'prepared', 'prepared_failover',
                 'committed', 'aborted'):
        return state
    return 'unknown'


def _prepared_summary(docs):
    out = []
    for doc in docs:
        out.append({
            'id': jsonable(doc.get('_id')),
            'state': _state(doc.get('state')),
            'txnNum': doc.get('txnNum'),
            'prepareTimestamp': jsonable(doc.get('prepareTimestamp')),
            'startOpTime': jsonable(doc.get('startOpTime')),
            'lastWriteOpTime': jsonable(doc.get('lastWriteOpTime')),
        })
    return out


def _coord_summary(docs):
    out = []
    for doc in docs:
        decision = doc.get('decision') or {}
        out.append({
            'id': jsonable(doc.get('_id')),
            'participants': doc.get('participants'),
            'decision': decision.get('decision', 'none'),
            'decision_doc': jsonable(decision),
        })
    return out


def _currentop_summary(client):
    try:
        resp = client.admin.command({'currentOp': 1, '$all': True})
    except Exception as e:  # noqa: BLE001
        return {'error': type(e).__name__ + ': ' + str(e), 'ops': []}
    ops = []
    for op in resp.get('inprog') or []:
        relevant = bool(op.get('waitingForLock')
                        or op.get('transaction')
                        or op.get('twoPhaseCommitCoordinator')
                        or op.get('op') in (
                            'prepareTransaction', 'commitTransaction',
                            'abortTransaction', 'coordinateCommitTransaction',
                            'recoverCommit'))
        if not relevant:
            continue
        ops.append({
            'lsid': jsonable(op.get('lsid')),
            'txnNumber': op.get('txnNumber'),
            'op': op.get('op'),
            'ns': op.get('ns'),
            'waitingForLock': op.get('waitingForLock'),
            'transaction': jsonable(op.get('transaction')),
            'twoPhaseCommitCoordinator': jsonable(
                op.get('twoPhaseCommitCoordinator')),
            'secs_running': op.get('secs_running'),
            'microsecs_running': op.get('microsecs_running'),
            'desc': op.get('desc'),
        })
        if len(ops) >= 25:
            break
    return {'error': None, 'ops': ops}


def _locks_summary(server_status):
    locks = server_status.get('locks') or {}
    keys = ('Global', 'Database', 'Collection', 'Transaction', 'Mutex',
            'oplog', 'ReplicationStateTransition')
    out = {}
    for key in keys:
        value = locks.get(key)
        if isinstance(value, dict):
            out[key] = jsonable(value)
    return out


def capture_server_observation(cluster, stage, target_lsid, txn_number,
                               client_outcome, stepdowns=None, extra=None,
                               include_currentop=True):
    """Collect server-side state for the target transaction at one stage."""
    out = {
        'stage': stage,
        'timestamp': time.time(),
        'client_outcome': client_outcome,
        'target_lsid': target_lsid,
        'target_txn_number': int(txn_number),
        'stepdowns': stepdowns or [],
        'coordinator_docs_by_role': {},
        'coordinator_docs_all_counts_by_role': {},
        'config_transactions_target_by_role': {},
        'config_transactions_state_counts_by_role': {},
        'prepared_docs_target_by_role': {},
        'prepared_lock_counts_by_role': {},
        'currentop': {'ops': []},
        'server_status_locks_by_role': {},
        'two_pc_metrics_by_shard': {},
        'two_pc_metrics_sum': {},
        'capture_errors': [],
    }
    for role in ROLES:
        try:
            port = _primary_port(cluster, role)
        except Exception as e:  # noqa: BLE001
            out['capture_errors'].append({
                'role': role, 'stage': 'primary_port',
                'error': type(e).__name__ + ': ' + str(e)})
            continue
        c = None
        try:
            c = direct_client(port)
            coord_docs = list(c['config']['transaction_coordinators'].find({}))
            txn_docs = list(c['config']['transactions'].find({}))
            target_coords = _filter_coord_docs(
                coord_docs, target_lsid, txn_number)
            target_txns = _filter_txn_docs(
                txn_docs, target_lsid, txn_number)
            out['coordinator_docs_by_role'][role] = {
                'target': _coord_summary(target_coords),
                'all_count': len(coord_docs),
            }
            out['coordinator_docs_all_counts_by_role'][role] = len(coord_docs)
            out['config_transactions_target_by_role'][role] = [
                {
                    'id': jsonable(d.get('_id')),
                    'state': _state(d.get('state')),
                    'txnNum': d.get('txnNum'),
                    'prepareTimestamp': jsonable(d.get('prepareTimestamp')),
                    'startOpTime': jsonable(d.get('startOpTime')),
                    'lastWriteOpTime': jsonable(d.get('lastWriteOpTime')),
                } for d in target_txns
            ]
            out['config_transactions_state_counts_by_role'][role] = dict(
                Counter(_state(d.get('state')) for d in txn_docs))
            prepared = [d for d in txn_docs if d.get('state') == 'prepared']
            out['prepared_docs_target_by_role'][role] = _prepared_summary(
                [d for d in target_txns if d.get('state') == 'prepared'])
            out['prepared_lock_counts_by_role'][role] = {
                'all_prepared': len(prepared),
                'target_prepared': sum(
                    1 for d in target_txns if d.get('state') == 'prepared'),
            }
            if include_currentop:
                out['currentop'] = _currentop_summary(c)
            else:
                out['currentop'] = {'error': None, 'ops': [], 'skipped': True}
            try:
                status = c.admin.command('serverStatus')
                out['server_status_locks_by_role'][role] = _locks_summary(status)
            except Exception as e:  # noqa: BLE001
                out['capture_errors'].append({
                    'role': role, 'stage': 'serverStatus',
                    'error': type(e).__name__ + ': ' + str(e)})
        except Exception as e:  # noqa: BLE001
            out['capture_errors'].append({
                'role': role, 'stage': 'capture',
                'error': type(e).__name__ + ': ' + str(e)})
        finally:
            if c is not None:
                try:
                    c.close()
                except Exception:
                    pass
    try:
        by_shard = two_pc_metrics_by_shard(cluster)
        out['two_pc_metrics_by_shard'] = {
            shard: {str(port): counters
                    for port, counters in by_shard.get(shard, {}).items()}
            for shard in SHARDS}
        out['two_pc_metrics_sum'] = {
            shard: sum_two_pc(by_shard.get(shard, {}))
            for shard in SHARDS}
    except Exception as e:  # noqa: BLE001
        out['capture_errors'].append({
            'role': 'shards', 'stage': 'two_pc_metrics',
            'error': type(e).__name__ + ': ' + str(e)})
    if extra:
        out['extra'] = jsonable(extra)
    return out


def summarize_target_states(observation):
    """Return a role-agnostic, de-labelled summary of the target's server state.

    This is the raw material for the enhanced canonical view.  It intentionally
    does not include failpoint names, stage labels, timestamps or raw metrics.
    """
    coordinator_docs = []
    participant_states = []
    prepared_target = []
    prepared_all = []
    for role in ROLES:
        entry = (observation.get('coordinator_docs_by_role') or {}).get(role)
        if isinstance(entry, dict):
            coordinator_docs.extend(entry.get('target') or [])
        txns = (observation.get('config_transactions_target_by_role') or {}).get(role) or []
        for txn in txns:
            participant_states.append(_state(txn.get('state')))
        prepared_target.extend(
            (observation.get('prepared_docs_target_by_role') or {}).get(role) or [])
        counts = (observation.get('prepared_lock_counts_by_role') or {}).get(role) or {}
        prepared_all.append(int(counts.get('all_prepared', 0)))
    decision = 'none'
    for doc in coordinator_docs:
        candidate = doc.get('decision') or 'none'
        if candidate in ('commit', 'abort'):
            decision = candidate
    coord_doc_state = 'absent'
    if coordinator_docs:
        coord_doc_state = ('present_' + decision) if decision != 'none' \
            else 'present_no_decision'
    ops = (observation.get('currentop') or {}).get('ops') or []
    waiting_ops = [op for op in ops if op.get('waitingForLock')]
    active_txn_ops = [
        op for op in ops
        if op.get('transaction') and op.get('op') in (
            'update', 'find', 'insert', 'delete', 'findAndModify',
            'commitTransaction', 'prepareTransaction', 'abortTransaction',
            'coordinateCommitTransaction', 'recoverCommit')]
    prepared_target_count = len(prepared_target)
    return {
        'coordinator_doc_state': coord_doc_state,
        'coordinator_decision': decision,
        'participant_state_multiset': sorted(participant_states),
        'prepared_lock_target_count': prepared_target_count,
        'prepared_lock_all_count': sum(prepared_all),
        'lock_waiter_present': bool(waiting_ops),
        'waiting_for_lock_count': len(waiting_ops),
        'active_transaction_op_count': len(active_txn_ops),
        'concurrent_transaction_op_while_prepared': bool(
            prepared_target_count > 0 and active_txn_ops),
        'client_outcome': observation.get('client_outcome', 'pending'),
    }
