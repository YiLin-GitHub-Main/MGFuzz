#!/usr/bin/env python3
"""P7.3 Step 1B: five deterministic sharded 2PC fault scenarios (Y-only)."""
from __future__ import annotations

import json
import time
import threading
from pathlib import Path

from bson.int64 import Int64
from pymongo import MongoClient, ReadPreference, WriteConcern
from pymongo.read_concern import ReadConcern
from pymongo.errors import OperationFailure, PyMongoError

from p7_history_oracle import make_txn_history_entry
from p73_multi_state import scenario_y_trajectory
from p73_sharded import DB, COLLECTION, INITIAL
from p73_sharded_oracle import (oracle_o1_sharded,
                                oracle_cross_shard_snapshot_observer,
                                oracle_non_tx_local_observer,
                                oracle_sharded_history)

ERROR_CODE_NAMES = {
    6: 'HostUnreachable', 50: 'MaxTimeMSExpired', 225: 'TransactionTooOld',
    251: 'NoSuchTransaction', 11602: 'InterruptedDueToReplStateChange',
}
UNKNOWN_CODES = {6, 11602}
UNKNOWN_TYPES = ('AutoReconnect', 'NetworkTimeout', 'ConnectionFailure',
                 'NotPrimaryError', 'ServerSelectionTimeoutError')


def jsonable(x):
    return json.loads(json.dumps(x, default=str))


def lsid_uuid(lsid):
    try:
        return str(lsid['id'].as_uuid())
    except Exception:
        return str(lsid.get('id'))


def make_client(port, socket_ms=30000, direct=False, read_pref=None):
    uri = f'mongodb://127.0.0.1:{port}/?directConnection=true' if direct else \
        f'mongodb://127.0.0.1:{port}/'
    kw = dict(retryWrites=False, serverSelectionTimeoutMS=2000,
              connectTimeoutMS=2000, socketTimeoutMS=socket_ms)
    if read_pref is not None:
        kw['read_preference'] = read_pref
    return MongoClient(uri, **kw)


def direct_client(port, socket_ms=15000, read_pref=None):
    return make_client(port, socket_ms=socket_ms, direct=True,
                       read_pref=read_pref)


def classify_error(e):
    code = getattr(e, 'code', None)
    name = getattr(e, 'codeName', None)
    details = getattr(e, 'details', None)
    if isinstance(details, dict):
        code = code if code is not None else details.get('code')
        name = name if name else details.get('codeName')
    try:
        code = int(code) if code is not None else None
    except Exception:
        code = None
    if not name and code is not None:
        name = ERROR_CODE_NAMES.get(code)
    if not name:
        name = type(e).__name__
    typename = type(e).__name__
    if code in UNKNOWN_CODES or typename in UNKNOWN_TYPES:
        result = 'unknown'
    elif isinstance(e, OperationFailure):
        result = 'failure'
    else:
        result = 'unknown'
    return result, code, name


def raw_update(client, session, txn_number, acct, delta, start=False,
               read_concern='snapshot'):
    cmd = {'update': COLLECTION,
           'updates': [{'q': {'_id': acct}, 'u': {'$inc': {'balance': delta}},
                        'multi': False}],
           'ordered': True, 'txnNumber': Int64(txn_number), 'autocommit': False}
    if start:
        cmd['startTransaction'] = True
        cmd['readConcern'] = {'level': read_concern}
    try:
        resp = client[DB].command(cmd, session=session)
        return {'client_result': 'success', 'error_code': None,
                'error_name': None,
                'reply_summary': jsonable({k: resp.get(k) for k in
                                           ('ok', 'n', 'nModified') if k in resp})}
    except Exception as e:
        cr, code, name = classify_error(e)
        return {'client_result': cr, 'error_code': code, 'error_name': name,
                'reply_summary': {'exception': type(e).__name__ + ': ' + str(e)}}


def raw_commit(client, session, txn_number, write_concern=None):
    cmd = {'commitTransaction': 1, 'txnNumber': Int64(txn_number),
           'autocommit': False}
    if write_concern:
        cmd['writeConcern'] = write_concern
    try:
        resp = client['admin'].command(cmd, session=session)
        return {'client_result': 'success', 'error_code': None,
                'error_name': None,
                'reply_summary': jsonable({k: resp.get(k) for k in
                                           ('ok', 'commitTimestamp',
                                            'writeConcernError') if k in resp})}
    except Exception as e:
        cr, code, name = classify_error(e)
        return {'client_result': cr, 'error_code': code, 'error_name': name,
                'reply_summary': {'exception': type(e).__name__ + ': ' + str(e)}}


def mongos_balances(client):
    s = client.start_session()
    try:
        docs = list(client[DB][COLLECTION].find({}, session=s))
        return {d['_id']: d['balance'] for d in docs}
    finally:
        try: s.end_session()
        except Exception: pass


def non_tx_local_read(client):
    s = client.start_session()
    try:
        out = {}
        for acct in ('A', 'B', 'C'):
            resp = client[DB].command(
                {'find': COLLECTION, 'filter': {'_id': acct},
                 'readConcern': {'level': 'local'}}, session=s)
            docs = resp.get('cursor', {}).get('firstBatch', [])
            out[acct] = docs[0]['balance'] if docs else None
        return out
    finally:
        try: s.end_session()
        except Exception: pass


def snapshot_read_new(client):
    s = client.start_session()
    try:
        s.start_transaction(read_concern=ReadConcern('snapshot'))
        docs = list(client[DB][COLLECTION].find({}, session=s))
        s.commit_transaction()
        return {d['_id']: d['balance'] for d in docs}
    finally:
        try: s.end_session()
        except Exception: pass


def open_snapshot(client):
    s = client.start_session()
    s.start_transaction(read_concern=ReadConcern('snapshot'))
    docs = list(client[DB][COLLECTION].find({}, session=s))
    return s, {d['_id']: d['balance'] for d in docs}


def read_open_snapshot(client, session):
    docs = list(client[DB][COLLECTION].find({}, session=session))
    return {d['_id']: d['balance'] for d in docs}


def close_snapshot(session, commit=True):
    try:
        if commit:
            session.commit_transaction()
        else:
            session.abort_transaction()
    except Exception:
        pass
    try:
        session.end_session()
    except Exception:
        pass


def read_node_balances(port):
    c = direct_client(port, read_pref=ReadPreference.SECONDARY_PREFERRED)
    s = c.start_session()
    try:
        docs = list(c[DB][COLLECTION].find({}, session=s))
        return {d['_id']: d['balance'] for d in docs}
    finally:
        try: s.end_session()
        except Exception: pass
        c.close()


def read_all_nodes(cluster):
    return {
        'shard0': {p: read_node_balances(p) for p in cluster.shard0_rs.ports},
        'shard1': {p: read_node_balances(p) for p in cluster.shard1_rs.ports},
    }


def wait_shard_consistent(cluster, expected, timeout=90):
    t0 = time.monotonic()
    last = None
    attempts = 0
    while time.monotonic() - t0 < timeout:
        attempts += 1
        try:
            nodes = read_all_nodes(cluster)
        except Exception as e:
            last = {'ok': False, 'violations': [type(e).__name__ + ': ' + str(e)]}
            time.sleep(0.5)
            continue
        s0 = [nodes['shard0'][p] for p in cluster.shard0_rs.ports]
        s1 = [nodes['shard1'][p] for p in cluster.shard1_rs.ports]
        last = {
            'ok': False,
            'shard0_nodes': s0, 'shard1_nodes': s1,
            'o1': oracle_o1_sharded(s0, s1, expected),
        }
        if last['o1']['ok']:
            return {'ok': True, 'elapsed_seconds': round(time.monotonic() - t0, 3),
                    'attempts': attempts,
                    'shard0_nodes': {p: nodes['shard0'][p] for p in cluster.shard0_rs.ports},
                    'shard1_nodes': {p: nodes['shard1'][p] for p in cluster.shard1_rs.ports},
                    'o1': last['o1']}
        time.sleep(0.5)
    return {'ok': False, 'elapsed_seconds': round(time.monotonic() - t0, 3),
            'attempts': attempts, 'timeout': True, 'last': last}


SHARD_ROLES = ('shard0', 'shard1')


def two_pc_metrics(cluster, role='all'):
    """Collect 2PC coordinator counters.

    P7.4 fix: the historical default collected only ``shard0``.  Coordinator
    ownership follows the shard of the first write document, so a transaction
    whose first write lands on ``shard1`` is coordinated by ``shard1`` and its
    counters were invisible.  The default is now ``all`` (shard0 + shard1).
    Explicit ``role='shard0'``/``'shard1'`` is retained for shard-local detail.
    """
    if role == 'all':
        out = {}
        for shard_role in SHARD_ROLES:
            out.update(two_pc_metrics(cluster, role=shard_role))
        return out
    if role not in SHARD_ROLES:
        raise ValueError('unknown shard role ' + str(role))
    rs = cluster.shard0_rs if role == 'shard0' else cluster.shard1_rs
    out = {}
    for p in rs.ports:
        c = direct_client(p)
        try:
            ss = c.admin.command('serverStatus')
            out[p] = ss.get('twoPhaseCommitCoordinator', {})
        finally:
            c.close()
    return out


def two_pc_metrics_by_shard(cluster):
    """Per-shard raw coordinator counters (shard0/shard1 primary + secondaries)."""
    return {shard_role: two_pc_metrics(cluster, role=shard_role)
            for shard_role in SHARD_ROLES}


def sum_two_pc(metrics_by_port):
    keys = ('totalCreated', 'totalStartedTwoPhaseCommit',
            'totalCommittedTwoPhaseCommit', 'totalAbortedTwoPhaseCommit')
    out = {k: 0 for k in keys}
    for sec in metrics_by_port.values():
        if isinstance(sec, dict):
            for k in keys:
                if isinstance(sec.get(k), (int, float)):
                    out[k] += sec[k]
    return out


def coordinator_doc_counts(cluster):
    out = {'shard0': {}, 'shard1': {}, 'config_primary': None}
    for shard_role, rs in (('shard0', cluster.shard0_rs),
                           ('shard1', cluster.shard1_rs)):
        for p in rs.ports:
            c = direct_client(p)
            try:
                out[shard_role][p] = c['config']['transaction_coordinators'].count_documents({})
            finally:
                c.close()
    cp = cluster.config_rs.primary_port()
    c = direct_client(cp)
    try:
        out['config_primary'] = c['config']['transaction_coordinators'].count_documents({})
    finally:
        c.close()
    return out


def coordinator_docs_on_port(port):
    c = direct_client(port)
    try:
        return jsonable(list(c['config']['transaction_coordinators'].find({})))
    finally:
        c.close()


def prepared_transactions_on_port(port):
    c = direct_client(port)
    try:
        docs = list(c['config']['transactions'].find({'state': 'prepared'}))
        return jsonable(docs)
    finally:
        c.close()


def configure_failpoint(port, name, mode='alwaysOn', data=None):
    c = direct_client(port)
    s = c.start_session()
    try:
        cmd = {'configureFailPoint': name, 'mode': mode}
        if data is not None:
            cmd['data'] = data
        resp = c.admin.command(cmd, session=s)
        return {'ok': True, 'port': port, 'name': name, 'mode': mode,
                'count': resp.get('count'), 'response': jsonable(resp)}
    except Exception as e:
        return {'ok': False, 'port': port, 'name': name, 'mode': mode,
                'error': type(e).__name__ + ': ' + str(e)}
    finally:
        try: s.end_session()
        except Exception: pass
        c.close()


def disable_failpoint(port, name):
    c = direct_client(port)
    s = c.start_session()
    try:
        resp = c.admin.command({'configureFailPoint': name, 'mode': 'off'}, session=s)
        return {'ok': True, 'port': port, 'name': name, 'response': jsonable(resp)}
    except Exception as e:
        return {'ok': False, 'port': port, 'name': name,
                'error': type(e).__name__ + ': ' + str(e)}
    finally:
        try: s.end_session()
        except Exception: pass
        c.close()


def wait_for_failpoint(port, name, target_count, timeout_ms=30000):
    c = direct_client(port, socket_ms=timeout_ms + 10000)
    s = c.start_session()
    t0 = time.monotonic()
    try:
        resp = c.admin.command({'waitForFailPoint': name,
                                'timesEntered': int(target_count),
                                'maxTimeMS': int(timeout_ms)}, session=s)
        return {'ok': True, 'elapsed_seconds': round(time.monotonic() - t0, 3),
                'response': jsonable(resp)}
    except Exception as e:
        return {'ok': False, 'elapsed_seconds': round(time.monotonic() - t0, 3),
                'error': type(e).__name__ + ': ' + str(e)}
    finally:
        try: s.end_session()
        except Exception: pass
        c.close()


def async_call(fn):
    holder = {}

    def worker():
        try:
            holder['result'] = fn()
        except Exception as e:
            holder['error'] = type(e).__name__ + ': ' + str(e)
        holder['finished'] = True
    t = threading.Thread(target=worker, daemon=True)
    t.start()
    return t, holder


def stepdown(port):
    c = direct_client(port, socket_ms=60000)
    s = c.start_session()
    try:
        resp = c.admin.command({'replSetStepDown': 30, 'force': True,
                                'secondaryCatchUpPeriodSecs': 0}, session=s)
        return {'ok': True, 'port': port, 'response': jsonable(resp)}
    except Exception as e:
        return {'ok': False, 'port': port, 'error': type(e).__name__ + ': ' + str(e)}
    finally:
        try: s.end_session()
        except Exception: pass
        c.close()


def wait_new_primary(rs, old_port, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        np = rs.primary_port()
        if np is not None and np != old_port:
            return np
        time.sleep(0.25)
    return None


def make_txn_entry(txn_id, session, txn_number, outcome, resolution,
                   from_acct='A', to_acct='B', amount=30):
    return make_txn_history_entry(
        txn_id=txn_id, lsid_uuid=lsid_uuid(session.session_id),
        txnNumber=txn_number, from_acct=from_acct, to_acct=to_acct,
        amount=amount, operations=[], commit_outcome=outcome,
        resolution=resolution, observer_snapshots=[])


def final_oracles(cluster, expected_final, transactions, cross_snapshots,
                  local_snapshots, final_balances):
    consistent = wait_shard_consistent(cluster, expected_final)
    o1 = consistent.get('o1') or {'ok': False, 'violations': ['no O1 result']}
    cross = oracle_cross_shard_snapshot_observer(
        INITIAL, final_balances, transactions, cross_snapshots)
    local = oracle_non_tx_local_observer(
        INITIAL, final_balances, transactions, local_snapshots)
    history = oracle_sharded_history(
        INITIAL, final_balances, transactions, cross_snapshots, local_snapshots)
    detail = history.get('details', {})
    oracles = {
        'O1': o1,
        'O4': detail.get('O4', {'ok': False}),
        'O5': detail.get('O5', {'ok': False}),
        'O_ref_model': detail.get('O_ref_model', {'ok': False}),
        'O_history': detail.get('O_history', {'ok': False}),
        'O_non_tx_local': detail.get('O_non_tx_local', local),
        'cross_shard_snapshot_observer': cross,
        'sharded_history': history,
    }
    return {
        'final_balances': final_balances,
        'expected_final': expected_final,
        'final_ok': final_balances == expected_final,
        'node_consistency': consistent,
        'oracles': oracles,
        'all_ok': bool(consistent.get('ok') and cross.get('ok')
                       and local.get('ok') and history.get('ok')),
    }


def prepare_transfer(client, session, txn_number, from_acct='A', to_acct='B',
                     amount=30):
    r1 = raw_update(client, session, txn_number, from_acct, -amount, start=True)
    r2 = raw_update(client, session, txn_number, to_acct, amount, start=False)
    return [r1, r2]


def base_scenario_meta():
    return {
        'session': 'explicit ClientSession',
        'retryWrites': False,
        'readConcern': 'snapshot',
        'writeConcern': 'majority',
    }



def intermediate_client_outcome(first_commit):
    if not isinstance(first_commit, dict):
        return 'pending'
    result = first_commit.get('client_result')
    if result == 'success':
        return 'pending'
    if result == 'unknown':
        return 'unknown'
    return 'failed'

def scenario_2pc1(cluster):
    client = make_client(cluster.mongos_port, socket_ms=60000)
    s = client.start_session()
    txn = 1
    sid = '2PC1_coord_failover_before_decision'
    old0 = cluster.shard0_rs.primary_port()
    initial = mongos_balances(client)
    snap_client = make_client(cluster.mongos_port, socket_ms=20000)
    snap_before = snapshot_read_new(snap_client)
    writes = prepare_transfer(client, s, txn)
    fp = configure_failpoint(old0, 'hangBeforeWritingDecision', mode='alwaysOn')
    holder = {}
    th, h = async_call(lambda: raw_commit(client, s, txn,
                                          write_concern={'w': 'majority'}))
    hit = wait_for_failpoint(old0, 'hangBeforeWritingDecision', 1, 30000)
    coord_doc = coordinator_docs_on_port(old0)
    # stepDown while the coordinator is paused before decision persistence.
    sth, sh = async_call(lambda: stepdown(old0))
    time.sleep(2.0)
    disabled = disable_failpoint(old0, 'hangBeforeWritingDecision')
    th.join(timeout=60); sth.join(timeout=60)
    first_commit = h.get('result') or {
        'client_result': 'unknown', 'error_code': None,
        'error_name': h.get('error')}
    step = sh.get('result') or {'ok': False, 'error': sh.get('error'), 'port': old0}
    new0 = wait_new_primary(cluster.shard0_rs, old0, timeout=60)
    step['new_primary'] = new0
    retry_commit = raw_commit(client, s, txn,
                              write_concern={'w': 'majority'})
    final = mongos_balances(client)
    txn_entry = make_txn_entry(sid, s, txn, 'committed', 'committed')
    cross_snaps = [
        {'phase': 'before', 'read_concern': 'snapshot', 'balances': snap_before},
        {'phase': 'after', 'read_concern': 'snapshot',
         'balances': snapshot_read_new(snap_client)},
    ]
    local_snaps = [
        {'phase': 'after_convergence', 'read_concern': 'local',
         'balances': non_tx_local_read(client)},
    ]
    oracle = final_oracles(cluster, {'A': 70, 'B': 130, 'C': 100},
                           [txn_entry], cross_snaps, local_snaps, final)
    traj = scenario_y_trajectory(sid, intermediate_client_outcome(first_commit))
    result = {
        'scenario_id': sid,
        'title': 'coordinator failover before persisting commit decision',
        'kind': 'commit', 'expected_final': {'A': 70, 'B': 130, 'C': 100},
        'failpoint': 'hangBeforeWritingDecision', 'failpoint_port': old0,
        'failpoint_configure': fp, 'failpoint_wait': hit,
        'failpoint_disable': disabled, 'failpoint_hit': bool(hit.get('ok')),
        'coordinator_doc_during_window': coord_doc,
        'initial_balances': initial, 'final_balances': final,
        'client_lsid': lsid_uuid(s.session_id), 'txn_number': txn,
        'session': base_scenario_meta(),
        'first_commit': first_commit, 'retry_commit': retry_commit,
        'stepdown': step, 'new_shard0_primary': new0,
        'writes': writes, 'oracle': oracle,
        'cross_snapshots': cross_snaps, 'local_snapshots': local_snaps,
        'pure_state_trajectory': traj,
        'raw_events': {
            'failpoint': fp, 'failpoint_wait': hit, 'failpoint_disable': disabled,
            'stepdown': step, 'first_commit': first_commit,
            'retry_commit': retry_commit,
        },
    }
    s.end_session(); client.close(); snap_client.close()
    return result


def scenario_2pc2(cluster):
    client = make_client(cluster.mongos_port, socket_ms=60000)
    s = client.start_session()
    txn = 1
    sid = '2PC2_coord_failover_after_commit_decision'
    old0 = cluster.shard0_rs.primary_port()
    initial = mongos_balances(client)
    snap_client = make_client(cluster.mongos_port, socket_ms=20000)
    snap_before = snapshot_read_new(snap_client)
    writes = prepare_transfer(client, s, txn)
    fp = configure_failpoint(old0, 'hangBeforeSendingCommit', mode='alwaysOn')
    th, h = async_call(lambda: raw_commit(client, s, txn,
                                          write_concern={'w': 'majority'}))
    hit = wait_for_failpoint(old0, 'hangBeforeSendingCommit', 1, 30000)
    coord_doc = coordinator_docs_on_port(old0)
    sth, sh = async_call(lambda: stepdown(old0))
    time.sleep(2.0)
    disabled = disable_failpoint(old0, 'hangBeforeSendingCommit')
    th.join(timeout=60); sth.join(timeout=60)
    first_commit = h.get('result') or {
        'client_result': 'unknown', 'error_code': None,
        'error_name': h.get('error')}
    step = sh.get('result') or {'ok': False, 'error': sh.get('error'), 'port': old0}
    new0 = wait_new_primary(cluster.shard0_rs, old0, timeout=60)
    step['new_primary'] = new0
    retry_commit = raw_commit(client, s, txn,
                              write_concern={'w': 'majority'})
    final = mongos_balances(client)
    txn_entry = make_txn_entry(sid, s, txn, 'committed', 'committed')
    cross_snaps = [
        {'phase': 'before', 'read_concern': 'snapshot', 'balances': snap_before},
        {'phase': 'after', 'read_concern': 'snapshot',
         'balances': snapshot_read_new(snap_client)},
    ]
    local_snaps = [{'phase': 'after_convergence', 'read_concern': 'local',
                    'balances': non_tx_local_read(client)}]
    oracle = final_oracles(cluster, {'A': 70, 'B': 130, 'C': 100},
                           [txn_entry], cross_snaps, local_snaps, final)
    traj = scenario_y_trajectory(sid, intermediate_client_outcome(first_commit))
    result = {
        'scenario_id': sid,
        'title': 'coordinator failover after durable commit decision',
        'kind': 'commit', 'expected_final': {'A': 70, 'B': 130, 'C': 100},
        'failpoint': 'hangBeforeSendingCommit', 'failpoint_port': old0,
        'failpoint_configure': fp, 'failpoint_wait': hit,
        'failpoint_disable': disabled, 'failpoint_hit': bool(hit.get('ok')),
        'coordinator_doc_during_window': coord_doc,
        'initial_balances': initial, 'final_balances': final,
        'client_lsid': lsid_uuid(s.session_id), 'txn_number': txn,
        'session': base_scenario_meta(),
        'first_commit': first_commit, 'retry_commit': retry_commit,
        'stepdown': step, 'new_shard0_primary': new0,
        'writes': writes, 'oracle': oracle,
        'cross_snapshots': cross_snaps, 'local_snapshots': local_snaps,
        'pure_state_trajectory': traj,
        'raw_events': {
            'failpoint': fp, 'failpoint_wait': hit, 'failpoint_disable': disabled,
            'stepdown': step, 'first_commit': first_commit,
            'retry_commit': retry_commit,
        },
    }
    s.end_session(); client.close(); snap_client.close()
    return result


def scenario_2pc3(cluster):
    client = make_client(cluster.mongos_port, socket_ms=60000)
    s = client.start_session()
    txn = 1
    sid = '2PC3_participant_prepare_fail_abort'
    p1 = cluster.shard1_rs.primary_port()
    initial = mongos_balances(client)
    snap_client = make_client(cluster.mongos_port, socket_ms=20000)
    snap_before = snapshot_read_new(snap_client)
    writes = prepare_transfer(client, s, txn)
    fp = configure_failpoint(
        p1, 'failCommand', mode='alwaysOn',
        data={'failCommands': ['prepareTransaction'], 'errorCode': 251,
              'failLocalClients': True, 'failInternalCommands': True})
    commit = raw_commit(client, s, txn,
                        write_concern={'w': 'majority'})
    hit = wait_for_failpoint(p1, 'failCommand', 1, 10000)
    disabled = disable_failpoint(p1, 'failCommand')
    final = mongos_balances(client)
    txn_entry = make_txn_entry(sid, s, txn, 'aborted', 'aborted')
    cross_snaps = [
        {'phase': 'before', 'read_concern': 'snapshot', 'balances': snap_before},
        {'phase': 'after', 'read_concern': 'snapshot',
         'balances': snapshot_read_new(snap_client)},
    ]
    local_snaps = [{'phase': 'after_convergence', 'read_concern': 'local',
                    'balances': non_tx_local_read(client)}]
    oracle = final_oracles(cluster, {'A': 100, 'B': 100, 'C': 100},
                           [txn_entry], cross_snaps, local_snaps, final)
    traj = scenario_y_trajectory(sid, 'pending')
    result = {
        'scenario_id': sid,
        'title': 'participant prepare failure drives coordinator abort',
        'kind': 'abort', 'expected_final': {'A': 100, 'B': 100, 'C': 100},
        'failpoint': 'failCommand', 'failpoint_port': p1,
        'failpoint_data': fp,
        'failpoint_configure': fp, 'failpoint_wait': hit,
        'failpoint_disable': disabled, 'failpoint_hit': bool(hit.get('ok')),
        'initial_balances': initial, 'final_balances': final,
        'client_lsid': lsid_uuid(s.session_id), 'txn_number': txn,
        'session': base_scenario_meta(), 'commit': commit,
        'writes': writes, 'oracle': oracle,
        'cross_snapshots': cross_snaps, 'local_snapshots': local_snaps,
        'pure_state_trajectory': traj,
        'raw_events': {'failpoint': fp, 'failpoint_wait': hit,
                       'failpoint_disable': disabled, 'commit': commit},
    }
    s.end_session(); client.close(); snap_client.close()
    return result


def scenario_2pc4(cluster):
    client = make_client(cluster.mongos_port, socket_ms=60000)
    s = client.start_session()
    txn = 1
    sid = '2PC4_participant_failover_while_prepared'
    old1 = cluster.shard1_rs.primary_port()
    initial = mongos_balances(client)
    snap_client = make_client(cluster.mongos_port, socket_ms=20000)
    snap_before = snapshot_read_new(snap_client)
    writes = prepare_transfer(client, s, txn)
    fp = configure_failpoint(old1, 'hangAfterSettingPrepareStartTime',
                             mode='alwaysOn')
    th, h = async_call(lambda: raw_commit(client, s, txn,
                                          write_concern={'w': 'majority'}))
    hit = wait_for_failpoint(old1, 'hangAfterSettingPrepareStartTime', 1, 30000)
    prepared_docs = prepared_transactions_on_port(old1)
    time.sleep(3.0)
    sth, sh = async_call(lambda: stepdown(old1))
    time.sleep(2.0)
    disabled = disable_failpoint(old1, 'hangAfterSettingPrepareStartTime')
    th.join(timeout=60); sth.join(timeout=60)
    first_commit = h.get('result') or {
        'client_result': 'unknown', 'error_code': None,
        'error_name': h.get('error')}
    step = sh.get('result') or {'ok': False, 'error': sh.get('error'), 'port': old1}
    new1 = wait_new_primary(cluster.shard1_rs, old1, timeout=60)
    step['new_primary'] = new1
    retry_commit = None
    if first_commit.get('client_result') != 'success':
        retry_commit = raw_commit(client, s, txn,
                                  write_concern={'w': 'majority'})
    final = mongos_balances(client)
    txn_entry = make_txn_entry(sid, s, txn, 'committed', 'committed')
    cross_snaps = [
        {'phase': 'before', 'read_concern': 'snapshot', 'balances': snap_before},
        {'phase': 'after', 'read_concern': 'snapshot',
         'balances': snapshot_read_new(snap_client)},
    ]
    local_snaps = [{'phase': 'after_convergence', 'read_concern': 'local',
                    'balances': non_tx_local_read(client)}]
    oracle = final_oracles(cluster, {'A': 70, 'B': 130, 'C': 100},
                           [txn_entry], cross_snaps, local_snaps, final)
    traj = scenario_y_trajectory(sid, intermediate_client_outcome(first_commit))
    result = {
        'scenario_id': sid,
        'title': 'participant failover while transaction is prepared',
        'kind': 'commit', 'expected_final': {'A': 70, 'B': 130, 'C': 100},
        'failpoint': 'hangAfterSettingPrepareStartTime', 'failpoint_port': old1,
        'failpoint_configure': fp, 'failpoint_wait': hit,
        'failpoint_disable': disabled, 'failpoint_hit': bool(hit.get('ok')),
        'prepared_transactions_during_window': prepared_docs,
        'initial_balances': initial, 'final_balances': final,
        'client_lsid': lsid_uuid(s.session_id), 'txn_number': txn,
        'session': base_scenario_meta(),
        'first_commit': first_commit, 'retry_commit': retry_commit,
        'stepdown': step, 'new_shard1_primary': new1,
        'writes': writes, 'oracle': oracle,
        'cross_snapshots': cross_snaps, 'local_snapshots': local_snaps,
        'pure_state_trajectory': traj,
        'raw_events': {
            'failpoint': fp, 'failpoint_wait': hit, 'failpoint_disable': disabled,
            'stepdown': step, 'first_commit': first_commit,
            'retry_commit': retry_commit,
        },
    }
    s.end_session(); client.close(); snap_client.close()
    return result


def scenario_2pc5(cluster):
    client = make_client(cluster.mongos_port, socket_ms=60000)
    s = client.start_session()
    txn = 1
    sid = '2PC5_asymmetric_commit_observer_window'
    p1 = cluster.shard1_rs.primary_port()
    initial = mongos_balances(client)
    snap_client = make_client(cluster.mongos_port, socket_ms=20000)
    snap_session, snap_before = open_snapshot(snap_client)
    writes = prepare_transfer(client, s, txn)
    fp = configure_failpoint(
        p1, 'failCommand', mode='alwaysOn',
        data={'failCommands': ['commitTransaction'], 'blockConnection': True,
              'failLocalClients': True, 'failInternalCommands': True})
    th, h = async_call(lambda: raw_commit(client, s, txn,
                                          write_concern={'w': 'majority'}))
    hit = wait_for_failpoint(p1, 'failCommand', 1, 30000)
    # Window is open: shard0 committed, shard1 commit blocked.
    local_during = non_tx_local_read(client)
    local_during_2 = non_tx_local_read(client)
    local_during_3 = non_tx_local_read(client)
    snap_during = read_open_snapshot(snap_client, snap_session)
    direct_during = {
        'shard0': {p: read_node_balances(p) for p in cluster.shard0_rs.ports},
        'shard1': {p: read_node_balances(p) for p in cluster.shard1_rs.ports},
    }
    coord_doc_window = coordinator_docs_on_port(cluster.shard0_rs.primary_port())
    prepared_docs = prepared_transactions_on_port(p1)
    disabled = disable_failpoint(p1, 'failCommand')
    th.join(timeout=60)
    commit = h.get('result') or {
        'client_result': 'unknown', 'error_code': None,
        'error_name': h.get('error')}
    final = mongos_balances(client)
    close_snapshot(snap_session, commit=True)
    txn_entry = make_txn_entry(sid, s, txn, 'committed', 'committed')
    cross_snaps = [
        {'phase': 'before', 'read_concern': 'snapshot', 'balances': snap_before},
        {'phase': 'during_window', 'read_concern': 'snapshot',
         'balances': snap_during},
        {'phase': 'after', 'read_concern': 'snapshot',
         'balances': snapshot_read_new(snap_client)},
    ]
    local_snaps = [
        {'phase': 'during_commit_window', 'read_concern': 'local', 'balances': local_during},
        {'phase': 'during_commit_window', 'read_concern': 'local', 'balances': local_during_2},
        {'phase': 'during_commit_window', 'read_concern': 'local', 'balances': local_during_3},
        {'phase': 'after_convergence', 'read_concern': 'local',
         'balances': non_tx_local_read(client)},
    ]
    oracle = final_oracles(cluster, {'A': 70, 'B': 130, 'C': 100},
                           [txn_entry], cross_snaps, local_snaps, final)
    transient = [x for x in (local_during, local_during_2, local_during_3)
                 if sum(v for v in x.values() if isinstance(v, int)) != 300]
    traj = scenario_y_trajectory(sid, 'pending')
    result = {
        'scenario_id': sid,
        'title': 'controlled asymmetric cross-shard commit visibility window',
        'kind': 'commit', 'expected_final': {'A': 70, 'B': 130, 'C': 100},
        'failpoint': 'failCommand', 'failpoint_port': p1,
        'failpoint_data': fp,
        'failpoint_configure': fp, 'failpoint_wait': hit,
        'failpoint_disable': disabled, 'failpoint_hit': bool(hit.get('ok')),
        'initial_balances': initial, 'final_balances': final,
        'client_lsid': lsid_uuid(s.session_id), 'txn_number': txn,
        'session': base_scenario_meta(), 'commit': commit,
        'window': {
            'direct_shard_balances': direct_during,
            'local_during': [local_during, local_during_2, local_during_3],
            'snapshot_during': snap_during,
            'coordinator_doc_during_window': coord_doc_window,
            'prepared_transactions_during_window': prepared_docs,
            'transient_non_tx_asymmetry_observed': bool(transient),
            'transient_examples': transient,
        },
        'writes': writes, 'oracle': oracle,
        'cross_snapshots': cross_snaps, 'local_snapshots': local_snaps,
        'pure_state_trajectory': traj,
        'raw_events': {'failpoint': fp, 'failpoint_wait': hit,
                       'failpoint_disable': disabled, 'commit': commit},
    }
    s.end_session(); client.close(); snap_client.close()
    return result


SCENARIO_FUNCS = {
    '2PC1_coord_failover_before_decision': scenario_2pc1,
    '2PC2_coord_failover_after_commit_decision': scenario_2pc2,
    '2PC3_participant_prepare_fail_abort': scenario_2pc3,
    '2PC4_participant_failover_while_prepared': scenario_2pc4,
    '2PC5_asymmetric_commit_observer_window': scenario_2pc5,
}
SCENARIO_IDS = list(SCENARIO_FUNCS.keys())


def scenario_x(cluster, scenario_id='X_operation_only'):
    client = make_client(cluster.mongos_port, socket_ms=60000)
    s = client.start_session()
    txn = 1
    initial = mongos_balances(client)
    snap_client = make_client(cluster.mongos_port, socket_ms=20000)
    snap_before = snapshot_read_new(snap_client)
    writes = prepare_transfer(client, s, txn)
    commit = raw_commit(client, s, txn, write_concern={'w': 'majority'})
    final = mongos_balances(client)
    txn_entry = make_txn_entry(scenario_id + '-X', s, txn, 'committed',
                               'committed')
    cross_snaps = [
        {'phase': 'before', 'read_concern': 'snapshot', 'balances': snap_before},
        {'phase': 'after', 'read_concern': 'snapshot',
         'balances': snapshot_read_new(snap_client)},
    ]
    local_snaps = [{'phase': 'after_convergence', 'read_concern': 'local',
                    'balances': non_tx_local_read(client)}]
    oracle = final_oracles(cluster, {'A': 70, 'B': 130, 'C': 100},
                           [txn_entry], cross_snaps, local_snaps, final)
    from p73_multi_state import scenario_x_trajectory
    result = {
        'scenario_id': scenario_id,
        'title': 'operation-only cross-shard 2PC transfer',
        'kind': 'commit', 'mode': 'X',
        'expected_final': {'A': 70, 'B': 130, 'C': 100},
        'failpoint': None, 'failpoint_hit': False,
        'initial_balances': initial, 'final_balances': final,
        'client_lsid': lsid_uuid(s.session_id), 'txn_number': txn,
        'session': base_scenario_meta(), 'commit': commit,
        'writes': writes, 'oracle': oracle,
        'cross_snapshots': cross_snaps, 'local_snapshots': local_snaps,
        'pure_state_trajectory': scenario_x_trajectory(),
        'raw_events': {'commit': commit},
    }
    s.end_session(); client.close(); snap_client.close()
    return result


def scenario_f(cluster, scenario_id):
    client = make_client(cluster.mongos_port, socket_ms=30000)
    s = client.start_session()
    initial = mongos_balances(client)
    snap_client = make_client(cluster.mongos_port, socket_ms=20000)
    snap_before = snapshot_read_new(snap_client)
    fp = None
    step = None
    if scenario_id == '2PC1_coord_failover_before_decision':
        p0 = cluster.shard0_rs.primary_port()
        fp = configure_failpoint(p0, 'hangBeforeWritingDecision', mode='alwaysOn')
        step = stepdown(p0)
        newp = wait_new_primary(cluster.shard0_rs, p0, timeout=60)
        if newp:
            step['new_primary'] = newp
        disabled = disable_failpoint(p0, 'hangBeforeWritingDecision')
        failpoint_name = 'hangBeforeWritingDecision'
    elif scenario_id == '2PC2_coord_failover_after_commit_decision':
        p0 = cluster.shard0_rs.primary_port()
        fp = configure_failpoint(p0, 'hangBeforeSendingCommit', mode='alwaysOn')
        step = stepdown(p0)
        newp = wait_new_primary(cluster.shard0_rs, p0, timeout=60)
        if newp:
            step['new_primary'] = newp
        disabled = disable_failpoint(p0, 'hangBeforeSendingCommit')
        failpoint_name = 'hangBeforeSendingCommit'
    elif scenario_id == '2PC3_participant_prepare_fail_abort':
        p1 = cluster.shard1_rs.primary_port()
        fp = configure_failpoint(
            p1, 'failCommand', mode='alwaysOn',
            data={'failCommands': ['prepareTransaction'], 'errorCode': 251,
                  'failLocalClients': True, 'failInternalCommands': True})
        time.sleep(0.2)
        disabled = disable_failpoint(p1, 'failCommand')
        failpoint_name = 'failCommand'
    elif scenario_id == '2PC4_participant_failover_while_prepared':
        p1 = cluster.shard1_rs.primary_port()
        fp = configure_failpoint(p1, 'hangAfterSettingPrepareStartTime',
                                 mode='alwaysOn')
        step = stepdown(p1)
        newp = wait_new_primary(cluster.shard1_rs, p1, timeout=60)
        if newp:
            step['new_primary'] = newp
        disabled = disable_failpoint(p1, 'hangAfterSettingPrepareStartTime')
        failpoint_name = 'hangAfterSettingPrepareStartTime'
    elif scenario_id == '2PC5_asymmetric_commit_observer_window':
        p1 = cluster.shard1_rs.primary_port()
        fp = configure_failpoint(
            p1, 'failCommand', mode='alwaysOn',
            data={'failCommands': ['commitTransaction'], 'blockConnection': True,
                  'failLocalClients': True, 'failInternalCommands': True})
        time.sleep(0.2)
        disabled = disable_failpoint(p1, 'failCommand')
        failpoint_name = 'failCommand'
    else:
        raise ValueError('unknown F scenario ' + str(scenario_id))
    final = mongos_balances(client)
    cross_snaps = [
        {'phase': 'before', 'read_concern': 'snapshot', 'balances': snap_before},
        {'phase': 'after', 'read_concern': 'snapshot',
         'balances': snapshot_read_new(snap_client)},
    ]
    local_snaps = [{'phase': 'after_convergence', 'read_concern': 'local',
                    'balances': non_tx_local_read(client)}]
    oracle = final_oracles(cluster, INITIAL, [], cross_snaps, local_snaps,
                           final)
    result = {
        'scenario_id': scenario_id,
        'title': 'fault-only control without target transaction',
        'kind': 'fault_only', 'mode': 'F',
        'expected_final': dict(INITIAL),
        'failpoint': failpoint_name, 'failpoint_hit': False,
        'failpoint_configure': fp, 'failpoint_disable': disabled,
        'stepdown': step,
        'initial_balances': initial, 'final_balances': final,
        'client_lsid': lsid_uuid(s.session_id), 'txn_number': None,
        'session': base_scenario_meta(), 'oracle': oracle,
        'cross_snapshots': cross_snaps, 'local_snapshots': local_snaps,
        'pure_state_trajectory': [],
        'raw_events': {'failpoint': fp, 'failpoint_disable': disabled,
                       'stepdown': step},
    }
    s.end_session(); client.close(); snap_client.close()
    return result


def run_mode(scenario_id, mode, cluster):
    if mode == 'X':
        r = scenario_x(cluster, scenario_id)
    elif mode == 'F':
        r = scenario_f(cluster, scenario_id)
    elif mode == 'Y':
        r = SCENARIO_FUNCS[scenario_id](cluster)
    else:
        raise ValueError('unknown mode ' + str(mode))
    r['mode'] = mode
    r['scenario_id'] = scenario_id
    return r
