#!/usr/bin/env python3
"""P7.4 Step 3b failpoint-synchronization helper.

The warm cluster reuses the same mongod processes, so the server-side
``timesEntered`` count of a failpoint is cumulative across rounds.  Step 2b
cold runs started every failpoint at count 0 and waited for ``timesEntered=1``.
In Step 3 warm rounds the same wait returned immediately on later rounds even
though the failpoint had not been hit in that round.  This module makes and
recovers the minimum fix: read the activation count from configureFailPoint,
then wait for ``activation_count + required_hits``.  It is intentionally a
Step 3b-local patch; Step 2b/Step 3 sources and frozen artifacts are untouched.
"""
from __future__ import annotations

import time as time_module
from contextlib import contextmanager

import p74_step2_scenarios as old_scenarios
import p74_step2b_scenarios as step2b_scenarios
from p73_step1_scenarios import direct_client


_AUX_RETRY_RECORDS = []
_AUX_BLOCK_RECORDS = []
AUX_RETRY_ERROR_CODE = 6  # HostUnreachable: safe generic retryable network error


class _StepDownTimeProxy:
    def __init__(self, base, release_delay):
        self.base = base
        self.release_delay = release_delay

    def sleep(self, seconds):
        if seconds == 2.0 and self.release_delay is not None:
            return self.base.sleep(self.release_delay)
        return self.base.sleep(seconds)

    def __getattr__(self, name):
        return getattr(self.base, name)


def fixed_wait_target(base_count, required_hits):
    """Return the cumulative timesEntered target for one new hit."""
    return int(base_count or 0) + int(required_hits)


@contextmanager
def fixed_failpoint_waits(aux_retry_sync=False, aux_update_order=False,
                          stepdown_release_delay=None,
                          aux_block_before_stepdown=False):
    """Patch configure/wait in both scenario modules for one operator run."""
    last_count = {}
    original = {
        'old_configure': old_scenarios.configure_failpoint,
        'old_wait': old_scenarios.wait_for_failpoint,
        'b_configure': step2b_scenarios.configure_failpoint,
        'b_wait': step2b_scenarios.wait_for_failpoint,
        'b_launch': step2b_scenarios._enhanced_launch_aux,
        'apply_operations': old_scenarios.apply_operations,
        'time': old_scenarios.time,
        'stepdown': old_scenarios.stepdown,
        'wait_new_primary': old_scenarios.wait_new_primary,
        'disable_failpoint': old_scenarios.disable_failpoint,
    }
    order_flags = {
        'reverse_aux_updates': False,
        'retry_aux_updates': False,
    }

    def counting_configure(port, name, mode='alwaysOn', data=None):
        result = original['old_configure'](port, name, mode=mode, data=data)
        if result.get('ok'):
            count = result.get('count')
            try:
                count = int(count) if count is not None else 0
            except (TypeError, ValueError):
                count = 0
            last_count[(port, name)] = count
            result['step3b_base_count'] = count
        return result

    def counting_wait(port, name, target_count, timeout_ms=30000):
        base = last_count.get((port, name), 0)
        target = fixed_wait_target(base, target_count)
        result = original['old_wait'](port, name, target, timeout_ms)
        result['step3b_base_count'] = base
        result['step3b_required_hits'] = int(target_count)
        result['step3b_target_count'] = target
        result['step3b_fixed_wait'] = True
        return result

    def send_update_with_retry(client, session, txn_number, acct, delta,
                               start, read_concern):
        result = old_scenarios.raw_update(
            client, session, txn_number, acct, delta, start=start,
            read_concern=read_concern)
        if (result.get('client_result') != 'success'
                and order_flags['retry_aux_updates']):
            attempts = 0
            for _ in range(10):
                time_module.sleep(0.5)
                attempts += 1
                # Re-use the same lsid/txnNumber and explicitly restart the
                # transaction on the participant.  The blocked first attempt
                # left an aborted participant state on the old primary; this is
                # the deterministic same-txnNumber retry window.
                result = old_scenarios.raw_update(
                    client, session, txn_number, acct, delta, start=True,
                    read_concern=read_concern)
                if result.get('client_result') == 'success':
                    break
            result['aux_retry_attempts'] = attempts
        return result

    def apply_operations_sync(client, session, txn_number, operations,
                              read_concern):
        if not (order_flags['reverse_aux_updates']
                or order_flags['retry_aux_updates']):
            return original['apply_operations'](
                client, session, txn_number, operations, read_concern)
        results = []
        for i, operation in enumerate(operations):
            amount = int(operation['amount'])
            if order_flags['reverse_aux_updates']:
                first = send_update_with_retry(
                    client, session, txn_number, operation['to'], amount,
                    (i == 0), read_concern)
                second = send_update_with_retry(
                    client, session, txn_number, operation['from'], -amount,
                    False, read_concern)
            else:
                first = send_update_with_retry(
                    client, session, txn_number, operation['from'], -amount,
                    (i == 0), read_concern)
                second = send_update_with_retry(
                    client, session, txn_number, operation['to'], amount,
                    False, read_concern)
            results.extend([first, second])
        return results

    def launch_with_aux_retry_sync(auxs, cluster, holders):
        # The target is already holding its prepared locks at this point
        # (_enhanced_launch_aux runs after the target failpoint wait).
        records = []
        if auxs:
            if aux_update_order:
                order_flags['reverse_aux_updates'] = True
                order_flags['retry_aux_updates'] = True
            if aux_block_before_stepdown:
                order_flags['retry_aux_updates'] = True
                block_port = cluster.shard0_rs.primary_port()
                block_result = step2b_scenarios.configure_failpoint(
                    block_port, 'failCommand', mode='alwaysOn',
                    data={
                        'failCommands': ['update'],
                        'namespace': 'buzzbee_p73.accounts',
                        'blockConnection': True,
                        'failLocalClients': True,
                        'failInternalCommands': True,
                    })
                _AUX_BLOCK_RECORDS.append({
                    'purpose': 'block_conflicting_aux_update_before_stepdown',
                    'port': block_port,
                    'configure': block_result,
                    'base_count': block_result.get('count'),
                    'rs': cluster.shard0_rs,
                })
            if aux_retry_sync:
                # The 13 shared W05/W06 branches are all on shard0's
                # participant/coordinator.  Keep the retry sync local to shard0;
                # placing it on shard1 as well perturbs the aux transaction before
                # its shard0 leg and can trigger an unnecessary failover.
                for shard_name, rs in (('shard0', cluster.shard0_rs),):
                    for port in rs.ports:
                        result = step2b_scenarios.configure_failpoint(
                            port, 'failCommand', mode={'times': 1},
                            data={
                                'failCommands': ['update'],
                                'namespace': 'buzzbee_p73.accounts',
                                'errorCode': AUX_RETRY_ERROR_CODE,
                                'failLocalClients': True,
                                'failInternalCommands': True,
                            })
                        records.append({
                            'shard': shard_name,
                            'port': port,
                            'name': 'failCommand',
                            'purpose': 'aux_same_txn_number_retry_sync',
                            'error_code': AUX_RETRY_ERROR_CODE,
                            'configure': result,
                        })
        threads = original['b_launch'](auxs, cluster, holders)
        _AUX_RETRY_RECORDS.extend(records)
        return threads

    old_scenarios.configure_failpoint = counting_configure
    old_scenarios.wait_for_failpoint = counting_wait
    step2b_scenarios.configure_failpoint = counting_configure
    step2b_scenarios.wait_for_failpoint = counting_wait
    if aux_retry_sync or aux_update_order or aux_block_before_stepdown:
        step2b_scenarios._enhanced_launch_aux = launch_with_aux_retry_sync
    if aux_update_order or aux_block_before_stepdown:
        old_scenarios.apply_operations = apply_operations_sync
    if stepdown_release_delay is not None:
        old_scenarios.time = _StepDownTimeProxy(
            original['time'], stepdown_release_delay)
    if aux_block_before_stepdown:
        def stepdown_with_aux_block(port):
            info = next(
                (x for x in _AUX_BLOCK_RECORDS
                 if x.get('purpose') ==
                 'block_conflicting_aux_update_before_stepdown'
                 and not x.get('processed')), None)
            if info is None:
                return original['stepdown'](port)
            info['processed'] = True
            base = info.get('base_count')
            if base is not None:
                info['wait'] = original['old_wait'](
                    info['port'], 'failCommand', int(base) + 1, 60000)
            result = original['stepdown'](port)
            try:
                info['new_primary_after_block'] = original[
                    'wait_new_primary'](info['rs'], port, timeout=60)
            except Exception as e:  # noqa: BLE001
                info['new_primary_after_block'] = None
                info['new_primary_error'] = type(e).__name__ + ': ' + str(e)
            info['release'] = original['disable_failpoint'](
                info['port'], 'failCommand')
            return result

        old_scenarios.stepdown = stepdown_with_aux_block
    try:
        yield last_count
    finally:
        old_scenarios.configure_failpoint = original['old_configure']
        old_scenarios.wait_for_failpoint = original['old_wait']
        step2b_scenarios.configure_failpoint = original['b_configure']
        step2b_scenarios.wait_for_failpoint = original['b_wait']
        step2b_scenarios._enhanced_launch_aux = original['b_launch']
        old_scenarios.apply_operations = original['apply_operations']
        old_scenarios.time = original['time']
        old_scenarios.stepdown = original['stepdown']


def flush_router_config(cluster):
    """Flush the mongos routing cache before a warm round."""
    client = direct_client(cluster.mongos_port, socket_ms=30000)
    try:
        response = client.admin.command({'flushRouterConfig': 1})
        return {
            'ok': response.get('ok') == 1,
            'response': {k: response[k] for k in response
                         if k in ('ok', 'errmsg', 'code', 'codeName')},
        }
    except Exception as e:  # noqa: BLE001
        return {'ok': False, 'error': type(e).__name__ + ': ' + str(e)}
    finally:
        client.close()


def run_operator_fixed(spec, cluster, flush_router=False, aux_retry_sync=False,
                       aux_update_order=False, stepdown_release_delay=None,
                       aux_block_before_stepdown=False):
    """Run one Step 2b operator with activation-relative failpoint waits.

    When requested, the mongos routing cache is explicitly refreshed before
    the operator begins; this is a per-round state reset, not a cluster
    restart.
    """
    global _AUX_RETRY_RECORDS, _AUX_BLOCK_RECORDS
    _AUX_RETRY_RECORDS = []
    _AUX_BLOCK_RECORDS = []
    router_flush = flush_router_config(cluster) if flush_router else None
    with fixed_failpoint_waits(
            aux_retry_sync=aux_retry_sync,
            aux_update_order=aux_update_order,
            stepdown_release_delay=stepdown_release_delay,
            aux_block_before_stepdown=aux_block_before_stepdown) as counts:
        result = step2b_scenarios.run_operator(spec, cluster)
    result['failpoint_wait_fix'] = {
        'strategy': 'activation_count_plus_required_hits',
        'configured_failpoints': len(counts),
        'source': 'adapters/mongodb/p74_step3b_scenarios.py',
    }
    result['router_flush_before_operator'] = router_flush
    result['aux_same_txn_retry_sync_failpoints'] = list(_AUX_RETRY_RECORDS)
    result['aux_update_order_sync'] = {
        'enabled': bool(aux_update_order),
        'strategy': 'conflicting_aux_reaches_failing_shard_first',
        'semantics_changed': False,
    }
    result['stepdown_release_delay_sync'] = {
        'enabled': stepdown_release_delay is not None,
        'seconds': stepdown_release_delay,
        'strategy': 'release_target_failpoint_while_stepdown_in_flight',
    }
    result['aux_block_before_stepdown_sync'] = {
        'enabled': bool(aux_block_before_stepdown),
        'strategy': 'block_conflicting_aux_update_then_stepdown',
        'records': list(_AUX_BLOCK_RECORDS),
    }
    return result


def run_operator_fixed_flush(spec, cluster, aux_retry_sync=False,
                             aux_update_order=False):
    return run_operator_fixed(
        spec, cluster, flush_router=True, aux_retry_sync=aux_retry_sync,
        aux_update_order=aux_update_order)
