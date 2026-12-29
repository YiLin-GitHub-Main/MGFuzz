#!/usr/bin/env python3
"""P7.4 Step 2: parameterised cold-start mutation scenarios.

Executes one manifest mutant against a fresh sharded cluster and returns a
complete event document: oracle results, raw protocol observations, failpoint
hits, concurrency/blocking evidence, target/auxiliary transaction histories
and the expected final balance vector.  The runner (scripts/p74_step2_run.py)
adds coverage, metrics, resource and denominator bookkeeping.
"""
from __future__ import annotations

import json
import threading
import time
import uuid

from p73_sharded import INITIAL
from p73_step1_scenarios import (async_call, close_snapshot,
                                 configure_failpoint, coordinator_doc_counts,
                                 disable_failpoint, direct_client,
                                 final_oracles, intermediate_client_outcome,
                                 jsonable, lsid_uuid, make_client,
                                 mongos_balances, non_tx_local_read,
                                 open_snapshot, raw_commit, raw_update,
                                 read_open_snapshot, snapshot_read_new,
                                 stepdown, wait_for_failpoint,
                                 wait_new_primary)


def _primary_port(cluster, shard):
    if shard == 'shard0':
        return cluster.shard0_rs.primary_port()
    if shard == 'shard1':
        return cluster.shard1_rs.primary_port()
    raise ValueError('unknown shard ' + str(shard))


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


def _fetch_coordinator_docs(port):
    c = direct_client(port)
    try:
        return list(c['config']['transaction_coordinators'].find({}))
    finally:
        c.close()


def _fetch_prepared_docs(port):
    c = direct_client(port)
    try:
        return list(c['config']['transactions'].find({'state': 'prepared'}))
    finally:
        c.close()


def _filter_coord_docs(docs, lsid, txn_number):
    out = []
    for doc in docs:
        try:
            if (_uuid_hex(doc['_id']['lsid']['id']) == lsid
                    and int(doc['_id'].get('txnNumber')) == int(txn_number)):
                out.append(doc)
        except Exception:
            continue
    return [jsonable(d) for d in out]


def _filter_prepared_docs(docs, lsid, txn_number):
    out = []
    for doc in docs:
        try:
            if (_uuid_hex(doc['_id']['id']) == lsid
                    and int(doc.get('txnNum')) == int(txn_number)):
                out.append(doc)
        except Exception:
            continue
    return [jsonable(d) for d in out]


def _capture_observation(cluster, stage, target_lsid, txn_number,
                         client_outcome, stepdown_shard=None):
    coord_by_shard = {}
    prepared_by_shard = {}
    for shard in ('shard0', 'shard1'):
        try:
            port = _primary_port(cluster, shard)
        except Exception:
            port = None
        if port is None:
            coord_by_shard[shard] = []
            prepared_by_shard[shard] = []
            continue
        try:
            coord_by_shard[shard] = _filter_coord_docs(
                _fetch_coordinator_docs(port), target_lsid, txn_number)
        except Exception as e:  # noqa: BLE001
            coord_by_shard[shard] = [{'capture_error': type(e).__name__ + ': ' + str(e)}]
        try:
            prepared_by_shard[shard] = _filter_prepared_docs(
                _fetch_prepared_docs(port), target_lsid, txn_number)
        except Exception as e:  # noqa: BLE001
            prepared_by_shard[shard] = [{'capture_error': type(e).__name__ + ': ' + str(e)}]
    return {
        'stage': stage,
        'client_outcome': client_outcome,
        'coord_docs_by_shard': coord_by_shard,
        'prepared_docs_by_shard': prepared_by_shard,
        'stepdown_shard': stepdown_shard,
    }


def _holder_outcome(holder):
    if not holder:
        return 'pending'
    if holder.get('finished') or holder.get('result') is not None or holder.get('error'):
        result = holder.get('result') or {
            'client_result': 'unknown', 'error_name': holder.get('error')}
        return intermediate_client_outcome(result)
    return 'pending'


def apply_operations(client, session, txn_number, operations, read_concern):
    results = []
    for i, operation in enumerate(operations):
        amount = int(operation['amount'])
        first = raw_update(client, session, txn_number, operation['from'], -amount,
                           start=(i == 0), read_concern=read_concern)
        second = raw_update(client, session, txn_number, operation['to'], amount,
                            start=False, read_concern=read_concern)
        results.extend([first, second])
    return results


def _all_success(results):
    return all(isinstance(r, dict) and r.get('client_result') == 'success'
               for r in results)


def _aux_outcome(updates, commit, retry):
    if not _all_success(updates):
        if any((isinstance(u, dict) and u.get('client_result') == 'unknown')
               for u in updates):
            if retry and retry.get('client_result') == 'success':
                return 'committed', retry
            return 'unknown', retry
        return 'aborted', retry
    if commit and commit.get('client_result') == 'success':
        return 'committed', retry
    if retry and retry.get('client_result') == 'success':
        return 'committed', retry
    if ((commit and commit.get('client_result') == 'unknown')
            or (retry and retry.get('client_result') == 'unknown')):
        return 'unknown', retry
    return 'aborted', retry


def _target_outcome(first, retry, expected):
    results = [r for r in (first, retry) if isinstance(r, dict)]
    success = any(r.get('client_result') == 'success' for r in results)
    if expected == 'committed':
        if success:
            return 'committed'
        if any(r.get('client_result') == 'unknown' for r in results):
            return 'unknown'
        return 'aborted'
    if success:
        return 'committed'
    return 'aborted'


def _wait_coord_docs_clear(cluster, timeout=45.0):
    t0 = time.monotonic()
    last = None
    while time.monotonic() - t0 < timeout:
        try:
            counts = coordinator_doc_counts(cluster)
        except Exception:
            time.sleep(0.5)
            continue
        vals = [v for shard in ('shard0', 'shard1')
                for v in (counts.get(shard) or {}).values() if isinstance(v, int)]
        if isinstance(counts.get('config_primary'), int):
            vals.append(counts['config_primary'])
        last = counts
        if not vals or max(vals) == 0:
            return True, counts
        time.sleep(0.5)
    return False, last


def _set_lock_timeout(cluster, ms):
    results = []
    for shard in ('shard0', 'shard1'):
        port = _primary_port(cluster, shard)
        c = direct_client(port)
        try:
            resp = c.admin.command('setParameter', 1,
                                   maxTransactionLockRequestTimeoutMillis=ms)
            results.append({'shard': shard, 'ok': True, 'response': json.loads(
                json.dumps(resp, default=str))})
        except Exception as e:  # noqa: BLE001
            results.append({'shard': shard, 'ok': False,
                            'error': type(e).__name__ + ': ' + str(e)})
        finally:
            c.close()
    return results


def _complete_stepdown(cluster, stepdown_spec, pending, stepdowns,
                       join_stepdown_first=False):
    sth, sh, old_primary = pending
    rs = (cluster.shard0_rs if stepdown_spec['shard'] == 'shard0'
          else cluster.shard1_rs)
    if join_stepdown_first:
        sth.join(timeout=60)
        new_primary = wait_new_primary(rs, old_primary, timeout=60)
    else:
        new_primary = wait_new_primary(rs, old_primary, timeout=60)
        sth.join(timeout=60)
    step = sh.get('result') or {
        'ok': False, 'error': sh.get('error'), 'port': old_primary}
    step['role'] = stepdown_spec['role']
    step['shard'] = stepdown_spec['shard']
    step['new_primary'] = new_primary
    stepdowns.append(step)
    time.sleep(1.0)
    return step, new_primary


def _launch_aux(auxs, cluster, holders):
    threads = {}
    for aux in auxs:
        client = make_client(cluster.mongos_port, socket_ms=60000)
        session = client.start_session()
        holder = {}
        holders[aux['txn_id']] = {
            'client': client, 'session': session, 'holder': holder,
            'txn': aux}

        def worker(txn=aux, h=holder, cl=client, sess=session):
            try:
                h['updates'] = apply_operations(
                    cl, sess, 1, txn['operations'], txn['read_concern'])
                h['commit'] = raw_commit(cl, sess, 1,
                                         write_concern=txn['write_concern'])
            except Exception as e:  # noqa: BLE001
                h['error'] = type(e).__name__ + ': ' + str(e)
            h['finished'] = True

        t = threading.Thread(target=worker, daemon=True)
        threads[aux['txn_id']] = t
        t.start()
    return threads


def run_mutant(spec, cluster):
    mutant_id = spec['mutant_id']
    target = spec['transactions'][0]
    auxs = spec['transactions'][1:]
    target_outcome_expected = spec['target_outcome']
    initial = None
    observations = []
    failpoints = []
    stepdowns = []
    txn_records = []
    target_writes = []
    threads = {}
    holders = {}

    client = make_client(cluster.mongos_port, socket_ms=60000)
    session = client.start_session()
    snap_client = make_client(cluster.mongos_port, socket_ms=30000)
    target_lsid = lsid_uuid(session.session_id)
    txn_number = 1
    snap_session = None
    try:
        lock_results = _set_lock_timeout(cluster, 10000)
        recipe = spec['fault_plan']['recipe']
        initial = mongos_balances(client)
        # Open one snapshot before the window; it is read *during* the window
        # without issuing a commitTransaction that could itself hit a
        # commitTransaction failCommand.  The prepare-failover recipe skips the
        # during-window observer because the failpoint holds the RSTL, and an
        # open snapshot would need to be aborted while that lock is held.
        if recipe == 'participant_prepared_stepdown':
            snap_before = snapshot_read_new(snap_client)
            snap_session = None
        else:
            snap_session, snap_before = open_snapshot(snap_client)
        target_writes = apply_operations(
            client, session, txn_number, target['operations'],
            target['read_concern'])
        observations.append(_capture_observation(
            cluster, 'initial', target_lsid, txn_number, 'pending'))

        # Configure every audited failpoint before launching the target commit.
        for event in spec['fault_plan']['events']:
            port = _primary_port(cluster, event['target_shard'])
            configured = configure_failpoint(
                port, event['name'], mode=event.get('mode', 'alwaysOn'),
                data=event.get('data'))
            failpoints.append({**event, 'port': port, 'configure': configured,
                               'wait': None, 'disable': None})

        holder = {}
        holder['thread'], holder['state'] = async_call(
            lambda: raw_commit(client, session, txn_number,
                               write_concern=target['write_concern']))

        block_recipe = recipe == 'coord_commit_block_participant'
        if block_recipe:
            coord_fp = failpoints[0]
            wait_events = [coord_fp]
        else:
            wait_events = list(failpoints)
        for fp in wait_events:
            fp['wait'] = wait_for_failpoint(fp['port'], fp['name'], 1, 60000)

        target_live = _holder_outcome(holder['state'])
        observations.append(_capture_observation(
            cluster, 'window', target_lsid, txn_number, target_live))
        skip_during_reads = recipe == 'participant_prepared_stepdown'
        if skip_during_reads:
            # The participant prepare failpoint holds the RSTL.  A fresh
            # snapshot/local read through mongos can wait for that lock until
            # the failpoint is released (observed as a 60 s stall that makes
            # the coordinator time out and abort).  The before/after
            # cross-shard snapshot observers still cover atomicity.
            snapshot_during = {'skipped': 'rstl_held_during_prepare_failover'}
            local_during = {'skipped': 'rstl_held_during_prepare_failover'}
        else:
            try:
                snapshot_during = read_open_snapshot(snap_client, snap_session)
            except Exception as e:  # noqa: BLE001
                snapshot_during = {'capture_error': type(e).__name__ + ': ' + str(e)}
            try:
                local_during = non_tx_local_read(client)
            except Exception as e:  # noqa: BLE001
                local_during = {'capture_error': type(e).__name__ + ': ' + str(e)}
        if snap_session is not None:
            try:
                close_snapshot(snap_session, commit=False)
                snap_session = None
            except Exception:
                pass

        # Start concurrent transactions while the target window is open.
        if auxs:
            threads = _launch_aux(auxs, cluster, holders)
            time.sleep(1.0)

        stepdown_spec = spec['fault_plan'].get('stepdown')
        step = None
        stepdown_pending = None
        if stepdown_spec:
            if stepdown_spec.get('role') == 'participant':
                # Give the prepared oplog entry time to reach majority before
                # failing over the prepared participant; otherwise a legal
                # rollback can abort the transaction.
                time.sleep(3.0)
            port = _primary_port(cluster, stepdown_spec['shard'])
            old_primary = port
            sth, sh = async_call(lambda: stepdown(old_primary))
            stepdown_pending = (sth, sh, old_primary)
            # Do not wait for the new primary while the old primary is still
            # parked in a failpoint: release the failpoint first, as in the
            # P7.3 failover scenarios.
            time.sleep(2.0)

        # Release the failpoints.  For the coordinator-hang + participant-
        # commit-block recipe the participant failpoint can only be entered
        # after the coordinator is released, so it is waited for separately.
        if block_recipe:
            coord_fp = failpoints[0]
            coord_fp['disable'] = disable_failpoint(coord_fp['port'], coord_fp['name'])
            if stepdown_pending:
                step, _new_primary = _complete_stepdown(
                    cluster, stepdown_spec, stepdown_pending, stepdowns)
                observations.append(_capture_observation(
                    cluster, 'post_stepdown', target_lsid, txn_number,
                    _holder_outcome(holder['state']),
                    stepdown_shard=stepdown_spec['shard']))
            participant_fp = failpoints[1]
            participant_fp['wait'] = wait_for_failpoint(
                participant_fp['port'], participant_fp['name'], 1, 60000)
            observations.append(_capture_observation(
                cluster, 'participant_block', target_lsid, txn_number,
                _holder_outcome(holder['state'])))
            participant_fp['disable'] = disable_failpoint(
                participant_fp['port'], participant_fp['name'])
        else:
            for fp in failpoints:
                fp['disable'] = disable_failpoint(fp['port'], fp['name'])
            if stepdown_pending:
                participant_failover = (
                    stepdown_spec.get('role') == 'participant')
                if participant_failover:
                    # Mirror the proven P7.3 2PC4 ordering: let the target
                    # commit finish (prepare response/commit) while the
                    # participant failover is in flight, then wait for the new
                    # primary.
                    holder['thread'].join(timeout=120)
                step, _new_primary = _complete_stepdown(
                    cluster, stepdown_spec, stepdown_pending, stepdowns,
                    join_stepdown_first=participant_failover)
                observations.append(_capture_observation(
                    cluster, 'post_stepdown', target_lsid, txn_number,
                    _holder_outcome(holder['state']),
                    stepdown_shard=stepdown_spec['shard']))

        holder['thread'].join(timeout=120)
        first_commit = holder['state'].get('result') or {
            'client_result': 'unknown', 'error_code': None,
            'error_name': holder['state'].get('error')}
        intermediate = intermediate_client_outcome(first_commit)
        for obs in observations:
            if obs.get('stage') in ('post_stepdown', 'participant_block'):
                obs['client_outcome'] = intermediate
        retry_commit = None
        if first_commit.get('client_result') != 'success':
            retry_commit = raw_commit(client, session, txn_number,
                                      write_concern=target['write_concern'])

        # Join concurrent auxiliary transactions.
        for tid, thread in threads.items():
            thread.join(timeout=120)
        aux_records = []
        for aux in auxs:
            info = holders.get(aux['txn_id']) or {}
            h = info.get('holder') or {}
            updates = h.get('updates') or []
            commit_result = h.get('commit')
            retry = None
            if commit_result and commit_result.get('client_result') != 'success':
                # Resolve an unknown/failed commit with an idempotent retry.
                retry = raw_commit(info['client'], info['session'], 1,
                                   write_concern=aux['write_concern'])
            outcome, retry = _aux_outcome(updates, commit_result, retry)
            resolution = outcome if outcome in ('committed', 'aborted') else None
            aux_records.append({
                'txn_id': aux['txn_id'], 'role': aux['role'],
                'operations': aux['operations'],
                'kind': aux['kind'],
                'coordinator_shard': aux.get('coordinator_shard'),
                'read_concern': aux['read_concern'],
                'write_concern': aux['write_concern'],
                'updates': updates, 'commit': commit_result, 'retry_commit': retry,
                'outcome': outcome, 'resolution': resolution,
                'lsid': lsid_uuid(info['session'].session_id) if info.get('session') else None,
                'finished': h.get('finished', False),
                'thread_alive': threads.get(aux['txn_id']).is_alive() if aux['txn_id'] in threads else None,
                'error': h.get('error'),
            })

        target_outcome = _target_outcome(first_commit, retry_commit,
                                         target_outcome_expected)
        target_resolution = target_outcome if target_outcome in ('committed', 'aborted') else None
        docs_clear_ok, docs_clear_counts = _wait_coord_docs_clear(cluster)
        final = mongos_balances(client)
        observations.append(_capture_observation(
            cluster, 'final', target_lsid, txn_number,
            'committed' if target_outcome == 'committed' else
            'aborted' if target_outcome == 'aborted' else 'unknown'))

        # Build the transaction history for the reference-model oracles.
        txn_records.append({
            'txn_id': mutant_id + '_T1', 'lsid_uuid': target_lsid,
            'txnNumber': txn_number,
            'from_acct': target['operations'][0]['from'],
            'to_acct': target['operations'][0]['to'],
            'amount': target['operations'][0]['amount'],
            'operations': target_writes,
            'commit_outcome': target_outcome,
            'resolution': target_resolution,
            'observer_snapshots': [],
            'role': 'target', 'read_concern': target['read_concern'],
            'write_concern': target['write_concern'],
        })
        for aux, rec in zip(auxs, aux_records):
            txn_records.append({
                'txn_id': mutant_id + '_' + aux['txn_id'],
                'lsid_uuid': rec['lsid'],
                'txnNumber': 1,
                'from_acct': aux['operations'][0]['from'],
                'to_acct': aux['operations'][0]['to'],
                'amount': aux['operations'][0]['amount'],
                'operations': rec['updates'],
                'commit_outcome': rec['outcome'],
                'resolution': rec['resolution'],
                'observer_snapshots': [],
                'role': aux['role'], 'read_concern': aux['read_concern'],
                'write_concern': aux['write_concern'],
            })

        # Expected final vector from the resolved transaction outcomes.
        expected = dict(INITIAL)
        applied = []
        for rec in txn_records:
            if rec['commit_outcome'] == 'committed' or (
                    rec['commit_outcome'] == 'unknown'
                    and rec['resolution'] == 'committed'):
                amount = int(rec['amount'])
                expected[rec['from_acct']] = expected.get(rec['from_acct'], 0) - amount
                expected[rec['to_acct']] = expected.get(rec['to_acct'], 0) + amount
                applied.append(rec['txn_id'])

        cross_snaps = [
            {'phase': 'before', 'read_concern': 'snapshot', 'balances': snap_before},
        ]
        if isinstance(snapshot_during, dict) and 'balances' in snapshot_during:
            cross_snaps.append({'phase': 'during_window',
                                'read_concern': 'snapshot',
                                'balances': snapshot_during})
        cross_snaps.append({'phase': 'after', 'read_concern': 'snapshot',
                            'balances': snapshot_read_new(snap_client)})
        local_snaps = []
        if isinstance(local_during, dict) and 'balances' in local_during:
            local_snaps.append({'phase': 'during_window',
                                'read_concern': 'local',
                                'balances': local_during})
        local_snaps.append({'phase': 'after_convergence',
                            'read_concern': 'local',
                            'balances': non_tx_local_read(client)})
        oracle = final_oracles(cluster, expected, txn_records, cross_snaps,
                               local_snaps, final)

        # The runner checks the expected target outcome separately; here we
        # only flag a mismatch in the event so the anomaly remains visible.
        result = {
            'mutant_id': mutant_id, 'title': spec['title'],
            'pattern': spec['pattern'], 'concurrency': spec['concurrency'],
            'kind': 'commit' if target_outcome_expected == 'committed' else 'abort',
            'expected_target_outcome': target_outcome_expected,
            'observed_target_outcome': target_outcome,
            'target_outcome_matches_manifest':
                target_outcome == target_outcome_expected,
            'initial_balances': initial, 'final_balances': final,
            'expected_final': expected, 'applied_txn_ids': applied,
            'target': {
                'operations': target['operations'],
                'coordinator_shard': target.get('coordinator_shard'),
                'read_concern': target['read_concern'],
                'write_concern': target['write_concern'],
                'writes': target_writes, 'first_commit': first_commit,
                'retry_commit': retry_commit, 'outcome': target_outcome,
                'lsid': target_lsid, 'txn_number': txn_number,
            },
            'auxiliary': aux_records,
            'failpoints': failpoints,
            'stepdowns': stepdowns,
            'concurrency_proof': {
                'aux_threads_alive_after_window': {
                    tid: (threads[tid].is_alive() if tid in threads else None)
                    for tid in holders},
                'threads': list(threads),
            },
            'protocol_observations': observations,
            'raw_snapshots': {
                'cross': cross_snaps, 'local': local_snaps,
            },
            'oracle': oracle,
            'coordinator_docs_clear': {
                'ok': docs_clear_ok, 'counts': docs_clear_counts,
            },
            'observation_consistency': {
                'config_transaction_coordinators_zero_after_run':
                    docs_clear_ok,
            },
            'lock_timeout_setting': lock_results,
        }
        return result
    finally:
        for tid, info in holders.items():
            try:
                info['session'].end_session()
            except Exception:
                pass
            try:
                info['client'].close()
            except Exception:
                pass
        if snap_session is not None:
            try:
                close_snapshot(snap_session, commit=False)
            except Exception:
                pass
        try:
            session.end_session()
        except Exception:
            pass
        try:
            client.close()
        except Exception:
            pass
        try:
            snap_client.close()
        except Exception:
            pass
        try:
            _set_lock_timeout(cluster, 5)
        except Exception:
            pass
