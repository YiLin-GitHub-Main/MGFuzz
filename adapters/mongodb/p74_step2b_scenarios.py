#!/usr/bin/env python3
"""P7.4 Step 2b: Y-only cold-start operators with server-side observation.

This module keeps the historical P7.4 scenario module untouched and adds:

* a capture hook that augments every historical observation stage with direct
  server-side snapshots (coordinator docs, config.transactions, prepared-lock
  counts, currentOp lock waiters, per-shard metrics);
* two new recipes that cannot be expressed by the old single-stepdown runner:
  ``dual_stepdown_prepared`` and ``recovery_second_stepdown``.
"""
from __future__ import annotations

import json
import time
from contextlib import contextmanager

import p74_step2_scenarios as old_scenarios
from p73_sharded import INITIAL
from p73_step1_scenarios import (async_call, configure_failpoint,
                                 disable_failpoint, direct_client,
                                 final_oracles, lsid_uuid, make_client,
                                 mongos_balances, non_tx_local_read,
                                 raw_commit, snapshot_read_new,
                                 stepdown, wait_for_failpoint,
                                 wait_new_primary)
from p74_server_state import capture_server_observation, summarize_target_states

CUSTOM_RECIPES = ('dual_stepdown_prepared', 'recovery_second_stepdown')
_ORIGINAL_CAPTURE = old_scenarios._capture_observation
_ORIGINAL_LAUNCH_AUX = old_scenarios._launch_aux
_ACTIVE_CONTEXT = {}


def _server_observation(cluster, stage, target_lsid, txn_number,
                        client_outcome, stepdowns=None):
    obs = capture_server_observation(
        cluster, stage, target_lsid, txn_number, client_outcome,
        stepdowns=stepdowns or [])
    obs['server_target_summary'] = summarize_target_states(obs)
    return obs


def _stage_observation(cluster, stage, target_lsid, txn_number,
                       client_outcome, stepdowns=None):
    obs = _server_observation(cluster, stage, target_lsid, txn_number,
                              client_outcome, stepdowns=stepdowns)
    return {
        'stage': stage,
        'client_outcome': client_outcome,
        'stepdowns': stepdowns or [],
        'server_observation': obs,
        'server_target_summary': obs['server_target_summary'],
    }


def _enhanced_capture(cluster, stage, target_lsid, txn_number,
                      client_outcome, stepdown_shard=None):
    _ACTIVE_CONTEXT.update({
        'cluster': cluster, 'target_lsid': target_lsid,
        'txn_number': txn_number,
    })
    obs = _ORIGINAL_CAPTURE(
        cluster, stage, target_lsid, txn_number, client_outcome,
        stepdown_shard=stepdown_shard)
    server = _server_observation(
        cluster, stage, target_lsid, txn_number, client_outcome,
        stepdowns=[{'shard': stepdown_shard, 'stage': stage}]
        if stepdown_shard else [])
    obs['server_observation'] = server
    obs['server_target_summary'] = server['server_target_summary']
    return obs


def _enhanced_launch_aux(auxs, cluster, holders):
    threads = _ORIGINAL_LAUNCH_AUX(auxs, cluster, holders)
    ctx = _ACTIVE_CONTEXT
    if ctx.get('capture_aux_blocked') and auxs:
        # Give the auxiliary transaction time to block on the target's
        # prepared locks before taking the server-side snapshot.
        time.sleep(1.0)
        obs = _stage_observation(
            cluster, 'aux_blocked', ctx.get('target_lsid'),
            ctx.get('txn_number'), 'pending')
        ctx.setdefault('extra_observations', []).append(obs)
    return threads


@contextmanager
def _capture_hook(capture_aux_blocked=False):
    original_capture = old_scenarios._capture_observation
    original_launch = old_scenarios._launch_aux
    _ACTIVE_CONTEXT.clear()
    _ACTIVE_CONTEXT.update({
        'capture_aux_blocked': bool(capture_aux_blocked),
        'extra_observations': [],
    })
    old_scenarios._capture_observation = _enhanced_capture
    old_scenarios._launch_aux = _enhanced_launch_aux
    try:
        yield
    finally:
        old_scenarios._capture_observation = original_capture
        old_scenarios._launch_aux = original_launch


def run_operator(spec, cluster):
    recipe = spec['fault_plan']['recipe']
    if recipe == 'dual_stepdown_prepared':
        return run_dual_stepdown_prepared(spec, cluster)
    if recipe == 'recovery_second_stepdown':
        return run_recovery_second_stepdown(spec, cluster)
    auxs = spec.get('transactions', [])[1:]
    with _capture_hook(capture_aux_blocked=bool(auxs)):
        result = old_scenarios.run_mutant(spec, cluster)
    extra = _ACTIVE_CONTEXT.get('extra_observations') or []
    if extra:
        observations = result.setdefault('protocol_observations', [])
        insert_at = None
        for index, obs in enumerate(observations):
            if obs.get('stage') == 'window':
                insert_at = index + 1
        if insert_at is None:
            observations.extend(extra)
        else:
            observations[insert_at:insert_at] = extra
    result['server_side_observation_enabled'] = True
    result['server_observation_stage_count'] = len(
        result.get('protocol_observations') or [])
    result['server_aux_blocked_observation_count'] = len(extra)
    return result


def _configure_fp(event, port, mode, data):
    result = configure_failpoint(port, event['name'], mode=mode, data=data)
    return {
        **event,
        'port': port,
        'mode': mode,
        'data': data,
        'configure': result,
        'configured_ports': [{'port': port, 'configure': result}],
        'wait': None,
        'disable': None,
        'disable_all': [],
        'hit_count': None,
        'required_hit': True,
    }


def _wait_fp(fp, port, target_count=1, timeout_ms=60000):
    fp['port'] = port
    fp['wait'] = wait_for_failpoint(port, fp['name'], target_count,
                                    timeout_ms)
    return fp


def _disable_fp(fp, ports=None, set_primary=None):
    ports = list(ports or [fp['port']])
    records = []
    primary_disable = None
    for port in ports:
        result = disable_failpoint(port, fp['name'])
        records.append({'port': port, 'disable': result})
        if set_primary is not None and port == set_primary:
            primary_disable = result
        if port == fp.get('port') and primary_disable is None:
            primary_disable = result
    fp['disable_all'] = records
    if primary_disable is not None:
        fp['disable'] = primary_disable
        count = ((primary_disable or {}).get('response') or {}).get('count')
        if count is not None:
            fp['hit_count'] = count
    return fp


def _holder_first_attempt(holder):
    return holder['state'].get('result') or {
        'client_result': 'unknown', 'error_code': None,
        'error_name': holder['state'].get('error')}


def _commit_attempts(client, session, txn_number, write_concern,
                     first=None, max_retries=2):
    attempts = []
    if first is not None:
        attempts.append(first)
        if first.get('client_result') == 'success':
            return attempts
    else:
        first = raw_commit(client, session, txn_number,
                           write_concern=write_concern)
        attempts.append(first)
        if first.get('client_result') == 'success':
            return attempts
    for _ in range(max_retries):
        time.sleep(0.5)
        attempt = raw_commit(client, session, txn_number,
                             write_concern=write_concern)
        attempts.append(attempt)
        if attempt.get('client_result') == 'success':
            break
    return attempts


def _target_outcome_from_attempts(attempts):
    for attempt in attempts:
        if attempt.get('client_result') == 'success':
            return 'committed'
    if any(attempt.get('client_result') == 'unknown' for attempt in attempts):
        return 'unknown'
    return 'aborted'


def _apply_target(expected, target, target_outcome):
    if target_outcome == 'committed':
        amount = int(target['operations'][0]['amount'])
        expected[target['operations'][0]['from']] = (
            expected.get(target['operations'][0]['from'], 0) - amount)
        expected[target['operations'][0]['to']] = (
            expected.get(target['operations'][0]['to'], 0) + amount)
    return expected


def _finish_single_target(spec, cluster, client, session, snap_client,
                          target, target_writes, initial, final,
                          target_outcome, attempts, observations, failpoints,
                          stepdowns, docs_clear_ok, docs_clear_counts,
                          snap_before, lock_results):
    target_lsid = lsid_uuid(session.session_id)
    txn_number = 1
    expected = dict(INITIAL)
    _apply_target(expected, target, target_outcome)
    cross_snaps = [
        {'phase': 'before', 'read_concern': 'snapshot',
         'balances': snap_before},
        {'phase': 'after', 'read_concern': 'snapshot',
         'balances': snapshot_read_new(snap_client)},
    ]
    local_snaps = [
        {'phase': 'after_convergence', 'read_concern': 'local',
         'balances': non_tx_local_read(client)},
    ]
    txn_record = {
        'txn_id': spec['mutant_id'] + '_T1',
        'lsid_uuid': target_lsid,
        'txnNumber': txn_number,
        'from_acct': target['operations'][0]['from'],
        'to_acct': target['operations'][0]['to'],
        'amount': target['operations'][0]['amount'],
        'operations': target_writes,
        'commit_outcome': target_outcome,
        'resolution': target_outcome
        if target_outcome in ('committed', 'aborted') else None,
        'observer_snapshots': [],
        'role': 'target',
        'read_concern': target['read_concern'],
        'write_concern': target['write_concern'],
    }
    oracle = final_oracles(cluster, expected, [txn_record], cross_snaps,
                           local_snaps, final)
    first_commit = attempts[0] if attempts else None
    retry_commit = attempts[-1] if len(attempts) > 1 else None
    return {
        'mutant_id': spec['mutant_id'],
        'title': spec['title'],
        'pattern': spec['pattern'],
        'concurrency': spec['concurrency'],
        'kind': 'commit' if spec['target_outcome'] == 'committed' else 'abort',
        'expected_target_outcome': spec['target_outcome'],
        'observed_target_outcome': target_outcome,
        'target_outcome_matches_manifest':
            target_outcome == spec['target_outcome'],
        'initial_balances': initial,
        'final_balances': final,
        'expected_final': expected,
        'applied_txn_ids': [spec['mutant_id'] + '_T1']
        if target_outcome == 'committed' else [],
        'target': {
            'operations': target['operations'],
            'coordinator_shard': target.get('coordinator_shard'),
            'read_concern': target['read_concern'],
            'write_concern': target['write_concern'],
            'writes': target_writes,
            'first_commit': first_commit,
            'retry_commit': retry_commit,
            'commit_attempts': attempts,
            'outcome': target_outcome,
            'lsid': target_lsid,
            'txn_number': txn_number,
        },
        'auxiliary': [],
        'failpoints': failpoints,
        'stepdowns': stepdowns,
        'concurrency_proof': {
            'threads': [],
            'aux_threads_alive_after_window': {},
        },
        'protocol_observations': observations,
        'raw_snapshots': {'cross': cross_snaps, 'local': local_snaps},
        'oracle': oracle,
        'coordinator_docs_clear': {
            'ok': docs_clear_ok,
            'counts': docs_clear_counts,
        },
        'observation_consistency': {
            'config_transaction_coordinators_zero_after_run': docs_clear_ok,
            'server_observation_stage_count': len(observations),
        },
        'lock_timeout_setting': lock_results,
        'server_side_observation_enabled': True,
    }


def _stepdown_record(sh, old_port, role, shard, new_primary):
    step = sh.get('result') or {
        'ok': False, 'error': sh.get('error'), 'port': old_port}
    step['role'] = role
    step['shard'] = shard
    step['new_primary'] = new_primary
    return step


def run_dual_stepdown_prepared(spec, cluster):
    """Coordinator and participant both step down while target is prepared."""
    target = spec['transactions'][0]
    target_outcome_expected = spec['target_outcome']
    client = make_client(cluster.mongos_port, socket_ms=60000)
    session = client.start_session()
    snap_client = make_client(cluster.mongos_port, socket_ms=30000)
    target_lsid = lsid_uuid(session.session_id)
    observations = []
    failpoints = []
    stepdowns = []
    initial = mongos_balances(client)
    lock_results = old_scenarios._set_lock_timeout(cluster, 10000)
    snap_before = snapshot_read_new(snap_client)
    target_writes = old_scenarios.apply_operations(
        client, session, 1, target['operations'], target['read_concern'])
    observations.append(_stage_observation(
        cluster, 'initial', target_lsid, 1, 'pending'))
    event = spec['fault_plan']['events'][0]
    coord_shard = target['coordinator_shard']
    participant_shard = 'shard1' if coord_shard == 'shard0' else 'shard0'
    old_coord = old_scenarios._primary_port(cluster, coord_shard)
    old_part = old_scenarios._primary_port(cluster, participant_shard)
    fp = _configure_fp(event, old_coord, event.get('mode', 'alwaysOn'),
                       event.get('data'))
    failpoints.append(fp)
    holder = {}
    holder['thread'], holder['state'] = async_call(
        lambda: raw_commit(client, session, 1,
                           write_concern=target['write_concern']))
    _wait_fp(fp, old_coord, 1, 60000)
    observations.append(_stage_observation(
        cluster, 'window', target_lsid, 1,
        old_scenarios._holder_outcome(holder['state'])))
    # Let the prepared oplog entry reach majority on the participant before
    # failing the participant shard.
    time.sleep(2.0)
    sth0, sh0 = async_call(lambda: stepdown(old_coord))
    sth1, sh1 = async_call(lambda: stepdown(old_part))
    time.sleep(1.0)
    _disable_fp(fp, [old_coord], set_primary=old_coord)
    new_coord = wait_new_primary(
        cluster.shard0_rs if coord_shard == 'shard0'
        else cluster.shard1_rs, old_coord, timeout=60)
    new_part = wait_new_primary(
        cluster.shard0_rs if participant_shard == 'shard0'
        else cluster.shard1_rs, old_part, timeout=60)
    sth0.join(timeout=60)
    sth1.join(timeout=60)
    stepdowns.append(_stepdown_record(
        sh0, old_coord, 'coordinator', coord_shard, new_coord))
    stepdowns.append(_stepdown_record(
        sh1, old_part, 'participant', participant_shard, new_part))
    observations.append(_stage_observation(
        cluster, 'post_stepdown', target_lsid, 1,
        old_scenarios._holder_outcome(holder['state']),
        stepdowns=stepdowns))
    holder['thread'].join(timeout=120)
    attempts = _commit_attempts(
        client, session, 1, target['write_concern'],
        first=_holder_first_attempt(holder))
    target_outcome = _target_outcome_from_attempts(attempts)
    docs_clear_ok, docs_clear_counts = old_scenarios._wait_coord_docs_clear(
        cluster)
    final = mongos_balances(client)
    observations.append(_stage_observation(
        cluster, 'final', target_lsid, 1, target_outcome,
        stepdowns=stepdowns))
    result = _finish_single_target(
        spec, cluster, client, session, snap_client, target, target_writes,
        initial, final, target_outcome, attempts, observations, failpoints,
        stepdowns, docs_clear_ok, docs_clear_counts, snap_before, lock_results)
    result['dual_fault'] = {
        'coordinator_shard': coord_shard,
        'participant_shard': participant_shard,
        'both_stepdown': True,
    }
    session.end_session()
    client.close()
    snap_client.close()
    old_scenarios._set_lock_timeout(cluster, 5)
    return result


def _configure_recovery_failpoints(cluster, event, coord_shard, scope):
    rs = (cluster.shard0_rs if coord_shard == 'shard0'
          else cluster.shard1_rs)
    primary = rs.primary_port()
    ports = list(rs.ports)
    if scope == 'secondaries':
        selected = [p for p in ports if p != primary]
    else:
        selected = ports
    results = []
    for port in selected:
        res = configure_failpoint(
            port, event['name'], mode=event.get('mode', 'alwaysOn'),
            data=event.get('data'))
        results.append({'port': port, 'configure': res})
    return results, selected


def run_recovery_second_stepdown(spec, cluster):
    """First coordinator failover, then a second failover during recovery."""
    target = spec['transactions'][0]
    client = make_client(cluster.mongos_port, socket_ms=60000)
    session = client.start_session()
    snap_client = make_client(cluster.mongos_port, socket_ms=30000)
    target_lsid = lsid_uuid(session.session_id)
    observations = []
    failpoints = []
    stepdowns = []
    initial = mongos_balances(client)
    lock_results = old_scenarios._set_lock_timeout(cluster, 10000)
    snap_before = snapshot_read_new(snap_client)
    target_writes = old_scenarios.apply_operations(
        client, session, 1, target['operations'], target['read_concern'])
    observations.append(_stage_observation(
        cluster, 'initial', target_lsid, 1, 'pending'))
    coord_shard = target['coordinator_shard']
    participant_shard = 'shard1' if coord_shard == 'shard0' else 'shard0'
    old_coord = old_scenarios._primary_port(cluster, coord_shard)
    events = spec['fault_plan']['events']
    initial_event = next(e for e in events if e.get('phase') == 'initial')
    recovery_events = [e for e in events if e.get('phase') == 'recovery']
    initial_fp = _configure_fp(
        initial_event, old_coord, initial_event.get('mode', 'alwaysOn'),
        initial_event.get('data'))
    failpoints.append(initial_fp)
    recovery_fps = []
    for recovery_event in recovery_events:
        recovery_scope = recovery_event.get('configure_scope', 'all_members')
        recovery_configs, recovery_ports = _configure_recovery_failpoints(
            cluster, recovery_event, coord_shard, recovery_scope)
        recovery_fp = {
            **recovery_event,
            'mode': recovery_event.get('mode', 'alwaysOn'),
            'data': recovery_event.get('data'),
            'configured_ports': recovery_configs,
            'configure': None,
            'wait': None,
            'disable': None,
            'disable_all': [],
            'hit_count': None,
            'required_hit': True,
            '_configure_scope': recovery_scope,
            '_ports': recovery_ports,
        }
        failpoints.append(recovery_fp)
        recovery_fps.append(recovery_fp)
    holder = {}
    holder['thread'], holder['state'] = async_call(
        lambda: raw_commit(client, session, 1,
                           write_concern=target['write_concern']))
    _wait_fp(initial_fp, old_coord, 1, 60000)
    observations.append(_stage_observation(
        cluster, 'window', target_lsid, 1,
        old_scenarios._holder_outcome(holder['state'])))
    sth, sh = async_call(lambda: stepdown(old_coord))
    time.sleep(1.0)
    _disable_fp(initial_fp, [old_coord], set_primary=old_coord)
    new_coord = wait_new_primary(
        cluster.shard0_rs if coord_shard == 'shard0'
        else cluster.shard1_rs, old_coord, timeout=60)
    sth.join(timeout=60)
    stepdowns.append(_stepdown_record(
        sh, old_coord, 'coordinator', coord_shard, new_coord))
    observations.append(_stage_observation(
        cluster, 'post_first_stepdown', target_lsid, 1,
        old_scenarios._holder_outcome(holder['state']),
        stepdowns=stepdowns))
    # The target commit thread enters coordinator recovery.  The recovery
    # failpoints are already armed on the members that can become primary.
    recovery_port = new_coord
    for recovery_fp in recovery_fps:
        _wait_fp(recovery_fp, recovery_port, 1, 60000)
        recovery_fp['configure'] = next(
            (c['configure'] for c in recovery_fp['configured_ports']
             if c['port'] == recovery_port), None)
    observations.append(_stage_observation(
        cluster, 'recovery_window', target_lsid, 1,
        old_scenarios._holder_outcome(holder['state']),
        stepdowns=stepdowns))
    second = spec['fault_plan']['stepdown_second']
    second_shard = second['shard']
    second_old = old_scenarios._primary_port(cluster, second_shard)
    second_rs = (cluster.shard0_rs if second_shard == 'shard0'
                 else cluster.shard1_rs)
    sth2, sh2 = async_call(lambda: stepdown(second_old))
    time.sleep(1.0)
    if second['role'] == 'participant':
        # Capture the participant-failover state while coordinator recovery
        # is still parked at the recovery failpoint.
        second_new = wait_new_primary(second_rs, second_old, timeout=60)
        sth2.join(timeout=60)
        stepdowns.append(_stepdown_record(
            sh2, second_old, second['role'], second_shard, second_new))
        observations.append(_stage_observation(
            cluster, 'post_second_stepdown', target_lsid, 1,
            old_scenarios._holder_outcome(holder['state']),
            stepdowns=stepdowns))
        for recovery_fp in recovery_fps:
            _disable_fp(recovery_fp, recovery_fp['_ports'],
                        set_primary=recovery_port)
    else:
        for recovery_fp in recovery_fps:
            _disable_fp(recovery_fp, recovery_fp['_ports'],
                        set_primary=recovery_port)
        second_new = wait_new_primary(second_rs, second_old, timeout=60)
        sth2.join(timeout=60)
        stepdowns.append(_stepdown_record(
            sh2, second_old, second['role'], second_shard, second_new))
        observations.append(_stage_observation(
            cluster, 'post_second_stepdown', target_lsid, 1,
            old_scenarios._holder_outcome(holder['state']),
            stepdowns=stepdowns))
    holder['thread'].join(timeout=120)
    attempts = _commit_attempts(
        client, session, 1, target['write_concern'],
        first=_holder_first_attempt(holder))
    target_outcome = _target_outcome_from_attempts(attempts)
    docs_clear_ok, docs_clear_counts = old_scenarios._wait_coord_docs_clear(
        cluster)
    final = mongos_balances(client)
    observations.append(_stage_observation(
        cluster, 'final', target_lsid, 1, target_outcome,
        stepdowns=stepdowns))
    result = _finish_single_target(
        spec, cluster, client, session, snap_client, target, target_writes,
        initial, final, target_outcome, attempts, observations, failpoints,
        stepdowns, docs_clear_ok, docs_clear_counts, snap_before, lock_results)
    result['recovery_second_fault'] = {
        'first_failover_shard': coord_shard,
        'recovery_failpoints': [
            {'name': fp['name'], 'scope': fp['_configure_scope'],
             'ports': fp['_ports']}
            for fp in recovery_fps],
        'second_failover_role': second['role'],
        'second_failover_shard': second_shard,
    }
    session.end_session()
    client.close()
    snap_client.close()
    old_scenarios._set_lock_timeout(cluster, 5)
    return result
