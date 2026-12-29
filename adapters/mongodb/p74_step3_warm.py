#!/usr/bin/env python3
"""P7.4 Step 3 warm-cluster reset, contamination and coverage helpers.

The warm runner keeps one ha8 cluster alive across many operator rounds.  This
module owns the deterministic reset gate and the per-round LLVM profile
collection/cleanup policy.  It never fabricates a ``waitingForLock`` signal:
``lock_waiter_present`` remains a retained raw observation in the enhanced
view, and reset readiness uses explicit prepared transaction/lock evidence.
"""
from __future__ import annotations

import json
import shutil
import time
from pathlib import Path

from pymongo import WriteConcern

from p73_sharded import DB, COLLECTION, INITIAL
from p73_step1_scenarios import (direct_client, jsonable, make_client,
                                 mongos_balances, wait_shard_consistent)

ROOT = Path(__file__).resolve().parents[2]
BASELINE_DIR = ROOT / 'config/baselines'
FAILPOINT_AUDIT = (BASELINE_DIR / 'failpoint_audit.json'
                   if (BASELINE_DIR / 'failpoint_audit.json').exists()
                   else ROOT / 'runs/p73_step1/failpoint_audit.json')
COVERAGE_ROLES = ('config', 'shard0', 'shard1')
PREFERRED_PRIMARIES_HA8 = {
    'config': 27440, 'shard0': 27450, 'shard1': 27460}


def load_failpoint_names():
    data = json.loads(FAILPOINT_AUDIT.read_text())
    return [fp['name'] for fp in data['failpoints']]


def _node_records(cluster):
    out = []
    for role, rs in (('config', cluster.config_rs),
                     ('shard0', cluster.shard0_rs),
                     ('shard1', cluster.shard1_rs)):
        for port in rs.ports:
            out.append({
                'role': role,
                'port': port,
                'rs': rs,
                'binary': rs.mongod,
                'coverage_dir': rs.base / f'node-{port}' / 'coverage',
            })
    return out


def _profile_cleanup(root):
    root = Path(root)
    removed = 0
    bytes_removed = 0
    if not root.exists():
        return {'removed': 0, 'bytes_removed': 0}
    for path in root.rglob('*'):
        if (path.is_file()
                and path.name.endswith(('.profraw', '.profdata', '.lcov'))):
            try:
                size = path.stat().st_size
                path.unlink()
                removed += 1
                bytes_removed += size
            except OSError:
                pass
    return {'removed': removed, 'bytes_removed': bytes_removed}


def cleanup_profile_files(root):
    return _profile_cleanup(root)


def cleanup_live_profraws(cluster):
    out = {}
    for node in _node_records(cluster):
        out[f"{node['role']}:{node['port']}"] = _profile_cleanup(
            node['coverage_dir'])
    out['mongos'] = _profile_cleanup(cluster.mongos.coverage)
    return out


def coverage_dump_all(cluster):
    results = []
    for node in _node_records(cluster):
        item = {'role': node['role'], 'port': node['port']}
        client = None
        try:
            client = direct_client(node['port'], socket_ms=90000)
            resp = client.admin.command({'coverageDump': 1})
            item['writeFileResult'] = resp.get('writeFileResult')
            item['ok'] = (resp.get('ok') == 1
                          and resp.get('writeFileResult') == 0)
            item['response_ok'] = resp.get('ok')
        except Exception as e:  # noqa: BLE001
            item['ok'] = False
            item['error'] = type(e).__name__ + ': ' + str(e)
        finally:
            if client is not None:
                client.close()
        results.append(item)
    return results


def gather_profraws(cluster):
    by_role = {role: [] for role in COVERAGE_ROLES}
    by_node = {}
    for node in _node_records(cluster):
        files = sorted(node['coverage_dir'].glob('*.profraw'))
        by_node[f"{node['role']}:{node['port']}"] = [str(p) for p in files]
        by_role[node['role']].extend(files)
    return by_role, by_node


def _raw_metrics(files):
    sizes = [Path(p).stat().st_size for p in files if Path(p).exists()]
    return {'count': len(sizes), 'bytes': sum(sizes),
            'files': [str(p) for p in files]}


def discard_round_coverage(cluster):
    t0 = time.monotonic()
    dump = coverage_dump_all(cluster)
    raw = {}
    for role, files in gather_profraws(cluster)[0].items():
        raw[role] = _raw_metrics(files)
    cleanup = cleanup_live_profraws(cluster)
    return {
        'dump': dump,
        'dump_ok': all(x.get('ok') for x in dump),
        'raw': raw,
        'raw_bytes': sum(v['bytes'] for v in raw.values()),
        'cleanup': cleanup,
        'seconds': round(time.monotonic() - t0, 3),
    }


def _compact_bytes(role_dir):
    if not role_dir.exists():
        return 0
    return sum(p.stat().st_size for p in role_dir.glob('*.json'))


def collect_round_coverage(cluster, outroot, mutant_id, tag):
    t0 = time.monotonic()
    dump = coverage_dump_all(cluster)
    files_by_role, files_by_node = gather_profraws(cluster)
    raw = {role: _raw_metrics(files) for role, files in files_by_role.items()}
    coverage = {}
    errors = []
    compact_bytes = 0
    for role in COVERAGE_ROLES:
        files = files_by_role.get(role) or []
        cov_dir = Path(outroot) / 'coverage' / mutant_id / tag / role
        binary = (cluster.config_rs.mongod if role == 'config'
                  else cluster.shard0_rs.mongod if role == 'shard0'
                  else cluster.shard1_rs.mongod)
        if not files:
            summary = {'role': role, 'error': 'no profraws',
                       'profraw_count': 0, 'B_count': None}
            coverage[role] = summary
            (cov_dir).mkdir(parents=True, exist_ok=True)
            (cov_dir / 'summary.json').write_text(
                json.dumps(summary, indent=2))
            errors.append(f'{role}:no_profraws')
            continue
        try:
            import p73_coverage
            summary = p73_coverage.collect_role(
                role, binary, [str(p) for p in files], cov_dir,
                full_equiv=False)
            coverage[role] = summary
            if summary.get('error') or summary.get('B_count') is None:
                errors.append(f"{role}:{summary.get('error') or 'no_B_count'}")
        except Exception as e:  # noqa: BLE001
            err = type(e).__name__ + ': ' + str(e)
            errors.append(f'{role}:{err}')
            coverage[role] = {'role': role, 'error': err,
                              'profraw_count': len(files),
                              'B_count': None}
            # Raw profiles are intentionally not retained: the warm
            # contract requires no .profraw/.profdata/.lcov residue.
        compact_bytes += _compact_bytes(cov_dir)
    cleanup = cleanup_live_profraws(cluster)
    return {
        'dump': dump,
        'dump_ok': all(x.get('ok') for x in dump),
        'files_by_node': files_by_node,
        'raw': raw,
        'raw_bytes': sum(v['bytes'] for v in raw.values()),
        'coverage': coverage,
        'compact_bytes': compact_bytes,
        'errors': errors,
        'cleanup': cleanup,
        'seconds': round(time.monotonic() - t0, 3),
    }


def _all_nodes(cluster):
    return _node_records(cluster)


def disable_all_failpoints(cluster, names):
    nodes = []
    for node in _all_nodes(cluster):
        failures = []
        disabled = 0
        client = None
        try:
            client = direct_client(node['port'], socket_ms=30000)
            for name in names:
                try:
                    resp = client.admin.command(
                        {'configureFailPoint': name, 'mode': 'off'})
                    if resp.get('ok') == 1:
                        disabled += 1
                    else:
                        failures.append({
                            'name': name, 'ok': resp.get('ok'),
                            'error': 'command_not_ok'})
                except Exception as e:  # noqa: BLE001
                    failures.append({
                        'name': name,
                        'error': type(e).__name__ + ': ' + str(e)})
        except Exception as e:  # noqa: BLE001
            failures.append({
                'name': '<client>',
                'error': type(e).__name__ + ': ' + str(e)})
        finally:
            if client is not None:
                client.close()
        nodes.append({
            'role': node['role'],
            'port': node['port'],
            'disabled_count': disabled,
            'failure_count': len(failures),
            'failures': failures[:20],
            'all_ok': not failures,
        })
    return {
        'names': list(names),
        'name_count': len(names),
        'node_count': len(nodes),
        'nodes': nodes,
        'all_ok': all(n['all_ok'] for n in nodes),
        'failure_count': sum(n['failure_count'] for n in nodes),
    }


def query_coordinator_docs_all(cluster):
    by_node = {}
    errors = []
    for node in _all_nodes(cluster):
        key = f"{node['role']}:{node['port']}"
        client = None
        try:
            client = direct_client(node['port'], socket_ms=30000)
            by_node[key] = int(client['config'][
                'transaction_coordinators'].count_documents({}))
        except Exception as e:  # noqa: BLE001
            by_node[key] = None
            errors.append({'node': key,
                           'error': type(e).__name__ + ': ' + str(e)})
        finally:
            if client is not None:
                client.close()
    vals = [v for v in by_node.values() if isinstance(v, int)]
    return {'by_node': by_node, 'max': max(vals) if vals else None,
            'all_zero': bool(vals) and all(v == 0 for v in vals)
            and not errors, 'errors': errors}


def query_prepared_transactions_all(cluster):
    by_node = {}
    errors = []
    for node in _all_nodes(cluster):
        key = f"{node['role']}:{node['port']}"
        client = None
        try:
            client = direct_client(node['port'], socket_ms=30000)
            by_node[key] = int(client['config'][
                'transactions'].count_documents({'state': 'prepared'}))
        except Exception as e:  # noqa: BLE001
            by_node[key] = None
            errors.append({'node': key,
                           'error': type(e).__name__ + ': ' + str(e)})
        finally:
            if client is not None:
                client.close()
    vals = [v for v in by_node.values() if isinstance(v, int)]
    return {'by_node': by_node, 'max': max(vals) if vals else None,
            'all_zero': bool(vals) and all(v == 0 for v in vals)
            and not errors, 'errors': errors}


def query_prepared_currentop_all(cluster):
    prepared = {}
    waiting = {}
    errors = []
    for node in _all_nodes(cluster):
        key = f"{node['role']}:{node['port']}"
        client = None
        try:
            client = direct_client(node['port'], socket_ms=30000)
            resp = client.admin.command({'currentOp': 1, '$all': True})
            pcount = 0
            wcount = 0
            for op in resp.get('inprog') or []:
                txn = op.get('transaction') or {}
                if isinstance(txn, dict) and txn.get('timePreparedMicros'):
                    pcount += 1
                if op.get('waitingForLock'):
                    wcount += 1
            prepared[key] = pcount
            waiting[key] = wcount
        except Exception as e:  # noqa: BLE001
            prepared[key] = None
            waiting[key] = None
            errors.append({'node': key,
                           'error': type(e).__name__ + ': ' + str(e)})
        finally:
            if client is not None:
                client.close()
    vals = [v for v in prepared.values() if isinstance(v, int)]
    return {
        'prepared_by_node': prepared,
        'waiting_for_lock_by_node': waiting,
        'prepared_max': max(vals) if vals else None,
        'prepared_all_zero': bool(vals) and all(v == 0 for v in vals)
        and not errors,
        'waiting_for_lock_count': sum(
            v for v in waiting.values() if isinstance(v, int)),
        'errors': errors,
    }


def _repl_stepdown(port, seconds=5):
    client = None
    try:
        client = direct_client(port, socket_ms=60000)
        resp = client.admin.command({
            'replSetStepDown': int(seconds),
            'force': True,
            'secondaryCatchUpPeriodSecs': 0,
        })
        return {'ok': True, 'port': port, 'seconds': int(seconds),
                'response_ok': resp.get('ok')}
    except Exception as e:  # noqa: BLE001
        # The command may legitimately return a transient error while the
        # member gives up primary.  The caller observes the actual primary.
        return {'ok': False, 'port': port, 'seconds': int(seconds),
                'error': type(e).__name__ + ': ' + str(e)}
    finally:
        if client is not None:
            client.close()


def _repl_freeze(port, seconds):
    client = None
    try:
        client = direct_client(port, socket_ms=30000)
        resp = client.admin.command({'replSetFreeze': int(seconds)})
        return {'ok': True, 'port': port, 'seconds': int(seconds),
                'response_ok': resp.get('ok')}
    except Exception as e:  # noqa: BLE001
        return {'ok': False, 'port': port, 'seconds': int(seconds),
                'error': type(e).__name__ + ': ' + str(e)}
    finally:
        if client is not None:
            client.close()


def _preferred_lag(rs, preferred_port):
    try:
        lag = rs.replication_lag()
    except Exception as e:  # noqa: BLE001
        return {'ok': False, 'error': type(e).__name__ + ': ' + str(e)}
    if not lag.get('ok'):
        return {'ok': False, 'lag': None, 'detail': lag}
    lags = lag.get('lags') or {}
    key = next((k for k in lags
                if str(k).endswith(':' + str(preferred_port))), None)
    if key is None:
        return {'ok': False, 'lag': None, 'detail': lag}
    value = lags.get(key)
    return {'ok': value is not None and value <= 1.0, 'lag': value,
            'member': key, 'detail': lag}


def normalize_primary(rs, preferred_port, lifetime=5, timeout=90.0,
                      freeze_seconds=30):
    """Restore a preferred replica-set primary without restarting the set.

    The naive "step down every non-preferred primary" loop livelocked because
    it removed freshly elected members before the preferred member could win.
    This implementation freezes the other non-preferred members, waits for the
    preferred member to catch up, steps down the current primary, waits for the
    preferred member to be elected, and unfreezes the others.  It avoids
    changing priorities or restarting any process.
    """
    t0 = time.monotonic()
    deadline = t0 + timeout
    initial = rs.primary_port()
    attempts = []
    if initial == preferred_port:
        return {
            'ok': True, 'initial': initial, 'final': initial,
            'preferred': preferred_port, 'attempts': [],
            'preferred_lag': None, 'freeze': [], 'unfreeze': [],
            'seconds': round(time.monotonic() - t0, 3),
        }
    frozen_ports = []
    freeze_results = []
    unfreeze_results = []
    catchup = None
    try:
        while time.monotonic() < deadline:
            current = rs.primary_port()
            if current == preferred_port:
                break
            if current is None:
                time.sleep(0.25)
                continue
            # Wait for the preferred member to be caught up before removing
            # the current primary.  A very stale candidate may fail election.
            catchup = _preferred_lag(rs, preferred_port)
            if not catchup.get('ok'):
                time.sleep(0.4)
                continue
            other_nonpreferred = [
                p for p in rs.ports
                if p != preferred_port and p != current]
            frozen_ports = other_nonpreferred
            freeze_results = [
                _repl_freeze(p, freeze_seconds) for p in other_nonpreferred]
            attempts.append({
                'current_primary': current,
                'frozen_ports': other_nonpreferred,
                'freeze_results': freeze_results,
                'preferred_lag': catchup.get('lag'),
            })
            step = _repl_stepdown(current, lifetime)
            attempts[-1]['stepdown'] = step
            wait_deadline = min(deadline, time.monotonic() + 20.0)
            while time.monotonic() < wait_deadline:
                newp = rs.primary_port()
                if newp == preferred_port:
                    break
                time.sleep(0.2)
            if rs.primary_port() == preferred_port:
                break
            # If a non-preferred member won despite the freeze, release the
            # freeze and retry after a short pause.  Do not livelock.
            unfreeze_results = [
                _repl_freeze(p, 0) for p in frozen_ports]
            frozen_ports = []
            time.sleep(0.5)
            if len(attempts) >= 8:
                break
    finally:
        if frozen_ports:
            unfreeze_results = [
                _repl_freeze(p, 0) for p in frozen_ports]
    final = rs.primary_port()
    ok = final == preferred_port
    return {
        'ok': ok, 'initial': initial, 'final': final,
        'preferred': preferred_port, 'attempts': attempts,
        'preferred_lag': (catchup or {}).get('lag'),
        'freeze': freeze_results, 'unfreeze': unfreeze_results,
        'seconds': round(time.monotonic() - t0, 3),
    }


def normalize_primaries(cluster, preferred=None, lifetime=5, timeout=90.0):
    preferred = preferred or PREFERRED_PRIMARIES_HA8
    t0 = time.monotonic()
    sets = {}
    for role, rs in (('config', cluster.config_rs),
                     ('shard0', cluster.shard0_rs),
                     ('shard1', cluster.shard1_rs)):
        if role == 'config':
            initial = rs.primary_port()
            sets[role] = {
                'ok': initial == preferred.get(role),
                'initial': initial, 'final': initial,
                'preferred': preferred.get(role), 'attempts': [],
                'waited_for_eligibility_seconds': 0.0,
                'seconds': 0.0,
                'mode': 'single-member-config-no-stepdown',
            }
        else:
            sets[role] = normalize_primary(
                rs, preferred.get(role), lifetime=lifetime,
                timeout=timeout)
    return {
        'preferred': preferred,
        'sets': sets,
        'all_ok': all(v.get('ok') for v in sets.values()),
        'lifetime_seconds': lifetime,
        'seconds': round(time.monotonic() - t0, 3),
    }


def apply_next_primary_policy(cluster, next_primaries, preferred=None,
                                freeze_seconds=30):
    """Keep the desired next primary eligible and freeze the other member.

    The cold Step 2b baseline consistently elected specific next primaries
    (e.g. shard0 27452 for W05/W06).  The warm reset restores the starting
    primary and then arms this deterministic election policy for the next
    operator round.  A missing role is fully unfrozen.
    """
    preferred = preferred or PREFERRED_PRIMARIES_HA8
    next_primaries = next_primaries or {}
    t0 = time.monotonic()
    commands = []
    all_ok = True
    for role, rs in (('shard0', cluster.shard0_rs),
                     ('shard1', cluster.shard1_rs)):
        next_port = next_primaries.get(role)
        pref = preferred.get(role)
        current = rs.primary_port()
        for port in rs.ports:
            if port == current:
                commands.append({
                    'role': role, 'port': port, 'action': 'skip_primary',
                    'seconds': 0, 'ok': True, 'error': None,
                })
                continue
            if next_port is None or port in (pref, next_port):
                action = 'unfreeze'
                res = _repl_freeze(port, 0)
            else:
                action = 'freeze'
                res = _repl_freeze(port, freeze_seconds)
            commands.append({
                'role': role, 'port': port, 'action': action,
                'seconds': 0 if action == 'unfreeze' else freeze_seconds,
                'ok': res.get('ok'), 'error': res.get('error'),
            })
            if not res.get('ok'):
                all_ok = False
    return {
        'next_primaries': next_primaries,
        'preferred': preferred,
        'freeze_seconds': freeze_seconds,
        'commands': commands,
        'all_ok': all_ok,
        'seconds': round(time.monotonic() - t0, 3),
    }


def _set_lock_timeout(cluster, ms=5):
    out = []
    for shard in ('shard0', 'shard1'):
        rs = cluster.shard0_rs if shard == 'shard0' else cluster.shard1_rs
        port = rs.primary_port()
        client = None
        try:
            client = direct_client(port, socket_ms=30000)
            resp = client.admin.command(
                'setParameter', 1,
                maxTransactionLockRequestTimeoutMillis=ms)
            out.append({'shard': shard, 'port': port, 'ok': True,
                        'response': jsonable(resp)})
        except Exception as e:  # noqa: BLE001
            out.append({'shard': shard, 'port': port, 'ok': False,
                        'error': type(e).__name__ + ': ' + str(e)})
        finally:
            if client is not None:
                client.close()
    return out


def _rs_health(rs, require_secondaries):
    st = rs.state()
    if not st.get('ok'):
        return {'ok': False, 'error': st.get('error'), 'state': st}
    members = st.get('members') or []
    primary = st.get('primary')
    secondaries = st.get('secondaries') or []
    all_healthy = all(m.get('health') == 1 for m in members)
    states_ok = all(m.get('state') in ('PRIMARY', 'SECONDARY')
                    for m in members)
    expected_members = len(rs.ports)
    lag = None
    lag_ok = True
    if require_secondaries:
        lag = rs.replication_lag()
        vals = list((lag.get('lags') or {}).values())
        lag_ok = bool(lag.get('ok')) and bool(vals) and all(
            v is not None and v <= 1.0 for v in vals)
    ok = (bool(primary) and len(members) == expected_members
          and len(secondaries) >= require_secondaries and all_healthy
          and states_ok and lag_ok)
    return {
        'ok': ok,
        'primary': primary,
        'secondaries': secondaries,
        'member_count': len(members),
        'expected_member_count': expected_members,
        'members': [
            {'id': m.get('id'), 'name': m.get('name'),
             'state': m.get('state'), 'health': m.get('health')}
            for m in members],
        'all_healthy': all_healthy,
        'states_ok': states_ok,
        'lag': lag,
        'lag_ok': lag_ok,
        'state': st,
    }


def wait_topology_healthy(cluster, timeout=90.0):
    t0 = time.monotonic()
    last = None
    while time.monotonic() - t0 < timeout:
        sets = {
            'config': _rs_health(cluster.config_rs, 0),
            'shard0': _rs_health(cluster.shard0_rs, 2),
            'shard1': _rs_health(cluster.shard1_rs, 2),
        }
        all_ok = all(v['ok'] for v in sets.values())
        last = {'sets': sets, 'all_ok': all_ok}
        if all_ok:
            break
        time.sleep(0.4)
    if last is None:
        last = {'sets': {}, 'all_ok': False}
    last['elapsed_seconds'] = round(time.monotonic() - t0, 3)
    return last


def reset_accounts(cluster):
    client = None
    try:
        client = make_client(cluster.mongos_port, socket_ms=60000)
        coll = client[DB][COLLECTION].with_options(
            write_concern=WriteConcern(w='majority'))
        deleted = coll.delete_many({})
        inserted = coll.insert_many(
            [{'_id': k, 'balance': v} for k, v in INITIAL.items()])
        return {'ok': True, 'deleted': deleted.deleted_count,
                'inserted': len(inserted.inserted_ids)}
    except Exception as e:  # noqa: BLE001
        return {'ok': False, 'error': type(e).__name__ + ': ' + str(e)}
    finally:
        if client is not None:
            client.close()


def verify_accounts(cluster):
    client = None
    try:
        client = make_client(cluster.mongos_port, socket_ms=60000)
        balances = mongos_balances(client)
        count = int(client[DB][COLLECTION].count_documents({}))
        direct0 = cluster.direct_docs('shard0')
        direct1 = cluster.direct_docs('shard1')
        consistency = wait_shard_consistent(cluster, INITIAL, timeout=30)
        expected0 = {'A': 100}
        expected1 = {'B': 100, 'C': 100}
        reasons = []
        if balances != INITIAL:
            reasons.append('mongos_balances_mismatch')
        if count != len(INITIAL):
            reasons.append(f'count={count}')
        if direct0 != expected0:
            reasons.append('shard0_docs_mismatch')
        if direct1 != expected1:
            reasons.append('shard1_docs_mismatch')
        if not consistency.get('ok'):
            reasons.append('replica_consistency_failed')
        return {
            'ok': not reasons,
            'reasons': reasons,
            'balances': balances,
            'count': count,
            'expected': INITIAL,
            'direct_docs': {'shard0': direct0, 'shard1': direct1},
            'node_consistency_ok': bool(consistency.get('ok')),
            'node_consistency_elapsed_seconds':
                consistency.get('elapsed_seconds'),
            'chunk_map': cluster.chunk_map(),
        }
    except Exception as e:  # noqa: BLE001
        return {'ok': False, 'reasons': ['verify_exception'],
                'error': type(e).__name__ + ': ' + str(e)}
    finally:
        if client is not None:
            client.close()


def _counts_summary(data, max_key):
    vals = [v for v in (data.get('by_node') or {}).values()
            if isinstance(v, int)]
    return {
        'by_node': data.get('by_node'),
        'max': max(vals) if vals else None,
        'all_zero': bool(vals) and all(v == 0 for v in vals)
        and not data.get('errors'),
        'errors': data.get('errors') or [],
    }


def evaluate_reset_gate(snapshot):
    """Pure reset-gate decision, also used by negative-sample unit tests."""
    reasons = []
    fp = snapshot.get('failpoints') or {}
    if not fp.get('all_ok'):
        reasons.append('failpoint_disable_failed')
    topo = snapshot.get('topology') or {}
    if not topo.get('all_ok'):
        reasons.append('replica_set_topology_unhealthy')
    pn = snapshot.get('primary_normalization')
    if pn is not None and not pn.get('all_ok'):
        reasons.append('preferred_primary_not_restored')
    for key, label, max_key in (
            ('coordinator_docs', 'coordinator_docs_remaining',
             'max'),
            ('prepared_transactions', 'prepared_transactions_remaining',
             'max'),
            ('prepared_locks', 'prepared_locks_remaining',
             'prepared_max')):
        item = snapshot.get(key) or {}
        all_zero = item.get('all_zero')
        if all_zero is None:
            all_zero = item.get('prepared_all_zero')
        value = item.get(max_key)
        if not all_zero or (isinstance(value, int) and value > 0):
            reasons.append(f'{label}:{value}')
    accounts = snapshot.get('accounts') or {}
    if not accounts.get('ok'):
        reasons.append('accounts_reset_failed')
    reset_info = snapshot.get('accounts_reset') or {}
    if not reset_info.get('ok'):
        reasons.append('accounts_reset_command_failed')
    post = snapshot.get('post_accounts') or {}
    if not (post.get('coordinator_docs_zero')
            and post.get('prepared_transactions_zero')
            and post.get('prepared_locks_zero')):
        reasons.append('post_accounts_cleanup_check_failed')
    mongos = snapshot.get('mongos') or {}
    if not mongos.get('ok'):
        reasons.append('mongos_unhealthy')
    next_policy = snapshot.get('next_primary_policy')
    if next_policy is not None and not next_policy.get('all_ok'):
        reasons.append('next_primary_policy_failed')
    return {'ok': not reasons, 'reasons': reasons}


def _mongos_health(cluster):
    client = None
    try:
        client = make_client(cluster.mongos_port, socket_ms=30000)
        ping = client.admin.command('ping')
        doc = client[DB][COLLECTION].find_one({'_id': 'A'})
        return {'ok': ping.get('ok') == 1,
                'ping_ok': ping.get('ok'),
                'account_read_ok': bool(doc),
                'account_doc': doc}
    except Exception as e:  # noqa: BLE001
        return {'ok': False, 'error': type(e).__name__ + ': ' + str(e)}
    finally:
        if client is not None:
            client.close()


def perform_reset_gate(cluster, gate_id, failpoint_names, timeout=45.0,
                       preferred_primaries=None, primary_lifetime=5,
                       next_primaries=None, next_primary_freeze_seconds=30):
    t0 = time.monotonic()
    failpoints = disable_all_failpoints(cluster, failpoint_names)
    if preferred_primaries is None:
        primary_normalization = {
            'all_ok': True, 'skipped': True,
            'reason': 'canonical-primary normalization disabled; topology/primary health checked',
        }
    else:
        primary_normalization = normalize_primaries(
            cluster, preferred=preferred_primaries, lifetime=primary_lifetime)
    topology = wait_topology_healthy(cluster)
    deadline = time.monotonic() + timeout
    coord = {'all_zero': False}
    prep = {'all_zero': False}
    locks = {'prepared_all_zero': False}
    while True:
        coord = query_coordinator_docs_all(cluster)
        prep = query_prepared_transactions_all(cluster)
        locks = query_prepared_currentop_all(cluster)
        if (coord.get('all_zero') and prep.get('all_zero')
                and locks.get('prepared_all_zero')):
            break
        if time.monotonic() >= deadline:
            break
        time.sleep(0.4)
    clean_before_accounts = bool(
        failpoints.get('all_ok') and topology.get('all_ok')
        and coord.get('all_zero') and prep.get('all_zero')
        and locks.get('prepared_all_zero'))
    if clean_before_accounts:
        accounts_reset = reset_accounts(cluster)
        accounts = verify_accounts(cluster)
    else:
        accounts_reset = {
            'ok': False, 'skipped': True,
            'reason': 'preconditions_not_clean_for_account_reset'}
        accounts = {'ok': False,
                    'reasons': ['skipped_due_to_prior_cleanup_failure']}
    # Post-account cleanup check: account reset is normal writes and should
    # not create coordinator/prepared state, but prove it before gating.
    post_coord = query_coordinator_docs_all(cluster)
    post_prep = query_prepared_transactions_all(cluster)
    post_locks = query_prepared_currentop_all(cluster)
    post_accounts_checks = {
        'coordinator_docs_zero': bool(post_coord.get('all_zero')),
        'prepared_transactions_zero': bool(post_prep.get('all_zero')),
        'prepared_locks_zero': bool(post_locks.get('prepared_all_zero')),
        'coordinator_docs_max': post_coord.get('max'),
        'prepared_transactions_max': post_prep.get('max'),
        'prepared_locks_max': post_locks.get('prepared_max'),
    }
    lock_timeout = _set_lock_timeout(cluster, 5)
    mongos_health = _mongos_health(cluster)
    if next_primaries is None:
        next_policy = {
            'all_ok': True, 'skipped': True,
            'reason': 'next-primary freeze policy disabled in final reset',
        }
    else:
        next_policy = apply_next_primary_policy(
            cluster, next_primaries, preferred=preferred_primaries,
            freeze_seconds=next_primary_freeze_seconds)
    snapshot = {
        'gate_id': gate_id,
        'timestamp': time.time(),
        'failpoints': failpoints,
        'primary_normalization': primary_normalization,
        'topology': topology,
        'coordinator_docs': _counts_summary(coord, 'max'),
        'prepared_transactions': _counts_summary(prep, 'max'),
        'prepared_locks': locks,
        'accounts_reset': accounts_reset,
        'accounts': accounts,
        'post_accounts_checks': post_accounts_checks,
        'lock_timeout': lock_timeout,
        'mongos': mongos_health,
        'next_primary_policy': next_policy,
        'seconds': round(time.monotonic() - t0, 3),
    }
    decision = evaluate_reset_gate({
        **snapshot,
        'prepared_locks': {
            'prepared_max': locks.get('prepared_max'),
            'prepared_all_zero': locks.get('prepared_all_zero'),
        },
        'post_accounts': post_accounts_checks,
        'accounts': accounts,
    })
    snapshot['ok'] = decision['ok']
    snapshot['reasons'] = decision['reasons']
    return snapshot


def summarize_reset_gate(gate):
    if not gate:
        return None
    return {
        'gate_id': gate.get('gate_id'),
        'ok': gate.get('ok'),
        'reasons': gate.get('reasons'),
        'seconds': gate.get('seconds'),
        'failpoints_all_ok': (gate.get('failpoints') or {}).get('all_ok'),
        'coordinator_docs_max': (gate.get('coordinator_docs') or {}).get(
            'max'),
        'prepared_transactions_max': (
            gate.get('prepared_transactions') or {}).get('max'),
        'prepared_locks_max': (
            gate.get('prepared_locks') or {}).get('prepared_max'),
        'accounts_ok': (gate.get('accounts') or {}).get('ok'),
        'topology_ok': (gate.get('topology') or {}).get('all_ok'),
        'primary_normalization_ok': (
            gate.get('primary_normalization') or {}).get('all_ok'),
        'preferred_primaries': (
            gate.get('primary_normalization') or {}).get('preferred'),
        'next_primary_policy_ok': (
            gate.get('next_primary_policy') or {}).get('all_ok'),
        'next_primaries': (
            gate.get('next_primary_policy') or {}).get('next_primaries'),
    }
