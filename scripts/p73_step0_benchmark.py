#!/usr/bin/env python3
"""P7.3 Step 0.2-0.4: minimal sharded 2PC topology, observers, coverage and cost."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

from bson.int64 import Int64
from pymongo import MongoClient, WriteConcern
from pymongo.read_concern import ReadConcern
from pymongo.errors import OperationFailure, PyMongoError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'adapters/mongodb'))
from p73_sharded import (ShardedCluster, DB, COLLECTION, INITIAL, MONGOD,
                         MONGOS, BUILT_MONGOS, REFERENCE_MONGOS)  # noqa: E402
import p73_coverage  # noqa: E402
from p73_sharded_oracle import (oracle_cross_shard_snapshot_observer,
                                oracle_non_tx_local_observer,
                                oracle_sharded_history)  # noqa: E402
from p7_history_oracle import make_txn_history_entry  # noqa: E402


def lsid_uuid(lsid):
    try:
        return str(lsid['id'].as_uuid())
    except Exception:
        return str(lsid.get('id'))


def make_client(uri, direct=False, socket_ms=10000):
    kw = dict(retryWrites=False, serverSelectionTimeoutMS=2000,
              connectTimeoutMS=2000, socketTimeoutMS=socket_ms)
    if direct:
        kw['directConnection'] = True
    return MongoClient(uri, **kw)


class ResourceMonitor(threading.Thread):
    def __init__(self, pids_by_role, base, interval=0.25):
        super().__init__(daemon=True)
        self.pids_by_role = pids_by_role
        self.base = Path(base)
        self.interval = interval
        self.stop_event = threading.Event()
        self.peak_rss = {}
        self.peak_rss_total = 0
        self.peak_disk = 0
        self.samples = 0

    def _rss(self, pid):
        try:
            for line in Path(f'/proc/{pid}/status').read_text().splitlines():
                if line.startswith('VmRSS:'):
                    return int(line.split()[1]) * 1024
        except Exception:
            return 0
        return 0

    def run(self):
        last_disk = 0
        while not self.stop_event.is_set():
            total = 0
            for role, pids in self.pids_by_role.items():
                role_rss = 0
                for pid in pids:
                    role_rss += self._rss(pid)
                total += role_rss
                self.peak_rss[role] = max(self.peak_rss.get(role, 0), role_rss)
            self.peak_rss_total = max(self.peak_rss_total, total)
            if time.monotonic() - last_disk >= 1.0:
                try:
                    p = subprocess.run(['du', '-sb', str(self.base)],
                                       stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                       text=True, timeout=10)
                    if p.returncode == 0:
                        self.peak_disk = max(self.peak_disk, int(p.stdout.split()[0]))
                    last_disk = time.monotonic()
                except Exception:
                    pass
            self.samples += 1
            time.sleep(self.interval)

    def stop(self):
        self.stop_event.set()
        self.join(timeout=5)


def two_pc_metrics(cluster):
    out = {}
    for role, rs in (('shard0', cluster.shard0_rs), ('shard1', cluster.shard1_rs)):
        p = rs.primary_port()
        c = make_client(f'mongodb://127.0.0.1:{p}/', direct=True)
        try:
            ss = c.admin.command('serverStatus')
            out[role] = ss.get('twoPhaseCommitCoordinator', {})
        except Exception as e:
            out[role] = {'error': type(e).__name__ + ': ' + str(e)}
        finally:
            c.close()
    return out


def coordinator_docs(cluster):
    p = cluster.config_rs.primary_port()
    c = make_client(f'mongodb://127.0.0.1:{p}/', direct=True)
    try:
        return c['config']['transaction_coordinators'].count_documents({})
    except Exception as e:
        return {'error': type(e).__name__ + ': ' + str(e)}
    finally:
        c.close()


def health(cluster):
    c = cluster.mongos_client()
    try:
        return {
            'mongos_ping': c.admin.command('ping').get('ok'),
            'replica_sets': {
                'config': cluster.config_rs.state(),
                'shard0': cluster.shard0_rs.state(),
                'shard1': cluster.shard1_rs.state(),
            },
            'configdb': cluster.mongos.configdb,
        }
    finally:
        c.close()


def reset_accounts(client):
    s = client.start_session()
    try:
        coll = client[DB][COLLECTION].with_options(
            write_concern=WriteConcern(w='majority'))
        for k, v in INITIAL.items():
            coll.update_one({'_id': k}, {'$set': {'balance': v}}, session=s)
    finally:
        try: s.end_session()
        except Exception: pass


def non_tx_local_read(client):
    s = client.start_session()
    try:
        resp = client[DB].command({'find': COLLECTION, 'filter': {},
                                   'readConcern': {'level': 'local'}}, session=s)
        docs = resp['cursor']['firstBatch']
        return {d['_id']: d['balance'] for d in docs}
    finally:
        try: s.end_session()
        except Exception: pass


def cross_shard_snapshot_read(client):
    s = client.start_session()
    try:
        s.start_transaction(read_concern=ReadConcern('snapshot'))
        docs = list(client[DB][COLLECTION].find({}, session=s))
        s.commit_transaction()
        return {d['_id']: d['balance'] for d in docs}
    finally:
        try: s.end_session()
        except Exception: pass


def sampler_start(client):
    stop = threading.Event()
    samples = []

    def worker():
        s = client.start_session()
        try:
            while not stop.is_set() and len(samples) < 1000:
                try:
                    resp = client[DB].command(
                        {'find': COLLECTION, 'filter': {},
                         'readConcern': {'level': 'local'}}, session=s)
                    docs = resp['cursor']['firstBatch']
                    bals = {d['_id']: d['balance'] for d in docs}
                    samples.append({'phase': 'during_commit_window',
                                    'read_concern': 'local', 'balances': bals})
                except Exception:
                    pass
                time.sleep(0.005)
        finally:
            try: s.end_session()
            except Exception: pass
    th = threading.Thread(target=worker, daemon=True)
    th.start()
    return th, stop, samples


def run_commit(client, txn_id, txn_number=1):
    s = client.start_session()
    t0 = time.monotonic()
    try:
        s.start_transaction(read_concern=ReadConcern('snapshot'),
                            write_concern=WriteConcern(w='majority'))
        coll = client[DB][COLLECTION]
        coll.update_one({'_id': 'A'}, {'$inc': {'balance': -30}}, session=s)
        coll.update_one({'_id': 'B'}, {'$inc': {'balance': 30}}, session=s)
        s.commit_transaction()
        return {'client_result': 'success', 'lsid': lsid_uuid(s.session_id),
                'txn_number': txn_number, 'elapsed_seconds': round(time.monotonic() - t0, 3)}
    except Exception as e:
        return {'client_result': 'failure', 'error': type(e).__name__ + ': ' + str(e),
                'lsid': lsid_uuid(s.session_id), 'txn_number': txn_number,
                'elapsed_seconds': round(time.monotonic() - t0, 3)}
    finally:
        try: s.end_session()
        except Exception: pass


def run_abort(client, txn_id, txn_number=1):
    s = client.start_session()
    t0 = time.monotonic()
    try:
        s.start_transaction(read_concern=ReadConcern('snapshot'),
                            write_concern=WriteConcern(w='majority'))
        coll = client[DB][COLLECTION]
        coll.update_one({'_id': 'A'}, {'$inc': {'balance': -20}}, session=s)
        coll.update_one({'_id': 'C'}, {'$inc': {'balance': 20}}, session=s)
        s.abort_transaction()
        return {'client_result': 'aborted', 'lsid': lsid_uuid(s.session_id),
                'txn_number': txn_number, 'elapsed_seconds': round(time.monotonic() - t0, 3)}
    except Exception as e:
        return {'client_result': 'failure', 'error': type(e).__name__ + ': ' + str(e),
                'lsid': lsid_uuid(s.session_id), 'txn_number': txn_number,
                'elapsed_seconds': round(time.monotonic() - t0, 3)}
    finally:
        try: s.end_session()
        except Exception: pass


def run_round(cluster, round_no, client, sampler_enabled=True):
    reset_accounts(client)
    before = non_tx_local_read(client)
    before_snap = cross_shard_snapshot_read(client)
    metrics_before = two_pc_metrics(cluster)
    coord_before = coordinator_docs(cluster)
    sampler = None
    stop = None
    samples = []
    if sampler_enabled:
        sampler, stop, samples = sampler_start(
            make_client(f'mongodb://127.0.0.1:{cluster.mongos_port}/'))
    commit = run_commit(client, f'SH-COMMIT-{round_no}', 1)
    if sampler is not None:
        stop.set(); sampler.join(timeout=5)
    after_commit = non_tx_local_read(client)
    after_commit_snap = cross_shard_snapshot_read(client)
    metrics_after_commit = two_pc_metrics(cluster)
    coord_after_commit = coordinator_docs(cluster)
    abort = run_abort(client, f'SH-ABORT-{round_no}', 2)
    after_abort = non_tx_local_read(client)
    after_abort_snap = cross_shard_snapshot_read(client)
    metrics_after_abort = two_pc_metrics(cluster)
    coord_after_abort = coordinator_docs(cluster)

    txn_commit = make_txn_history_entry(
        txn_id=f'SH-COMMIT-{round_no}', lsid_uuid=commit['lsid'], txnNumber=1,
        from_acct='A', to_acct='B', amount=30, operations=[],
        commit_outcome='committed' if commit['client_result'] == 'success' else 'unknown',
        resolution='committed' if commit['client_result'] == 'success' else None,
        observer_snapshots=[])
    txn_abort = make_txn_history_entry(
        txn_id=f'SH-ABORT-{round_no}', lsid_uuid=abort['lsid'], txnNumber=2,
        from_acct='A', to_acct='C', amount=20, operations=[],
        commit_outcome='aborted' if abort['client_result'] == 'aborted' else 'unknown',
        resolution='aborted' if abort['client_result'] == 'aborted' else None,
        observer_snapshots=[])
    cross_snaps = [
        {'phase': 'before_commit', 'read_concern': 'snapshot', 'balances': before_snap},
        {'phase': 'after_commit', 'read_concern': 'snapshot', 'balances': after_commit_snap},
        {'phase': 'after_abort', 'read_concern': 'snapshot', 'balances': after_abort_snap},
    ]
    local_snaps = samples + [
        {'phase': 'after_convergence', 'read_concern': 'local', 'balances': after_commit},
        {'phase': 'after_convergence', 'read_concern': 'local', 'balances': after_abort},
    ]
    oracle_cross = oracle_cross_shard_snapshot_observer(
        INITIAL, after_abort, [txn_commit, txn_abort], cross_snaps)
    oracle_local = oracle_non_tx_local_observer(
        INITIAL, after_abort, [txn_commit, txn_abort], local_snaps)
    oracle_all = oracle_sharded_history(
        INITIAL, after_abort, [txn_commit, txn_abort], cross_snaps, local_snaps)
    # Determine 2PC coordinator role from metric deltas.
    coord_roles = {}
    for role in ('shard0', 'shard1'):
        mb = metrics_before.get(role, {})
        ma = metrics_after_commit.get(role, {})
        delta = {}
        if isinstance(mb, dict) and isinstance(ma, dict):
            for k in ('totalCreated', 'totalStartedTwoPhaseCommit',
                      'totalCommittedTwoPhaseCommit', 'totalAbortedTwoPhaseCommit'):
                if isinstance(mb.get(k), (int, float)) and isinstance(ma.get(k), (int, float)):
                    delta[k] = ma[k] - mb[k]
        coord_roles[role] = delta
    coord_commit = [r for r, d in coord_roles.items()
                    if d.get('totalStartedTwoPhaseCommit', 0) > 0
                    or d.get('totalCommittedTwoPhaseCommit', 0) > 0]
    coordinator_role = coord_commit[0] if len(coord_commit) == 1 else coord_commit
    abort_roles = {}
    for role in ('shard0', 'shard1'):
        mb = metrics_after_commit.get(role, {})
        ma = metrics_after_abort.get(role, {})
        delta = {}
        if isinstance(mb, dict) and isinstance(ma, dict):
            for k in ('totalCreated', 'totalStartedTwoPhaseCommit',
                      'totalCommittedTwoPhaseCommit', 'totalAbortedTwoPhaseCommit'):
                if isinstance(mb.get(k), (int, float)) and isinstance(ma.get(k), (int, float)):
                    delta[k] = ma[k] - mb[k]
        abort_roles[role] = delta
    abort_coord = [r for r, d in abort_roles.items()
                   if d.get('totalCreated', 0) > 0
                   or d.get('totalAbortedTwoPhaseCommit', 0) > 0]
    abort_coordinator_role = abort_coord[0] if len(abort_coord) == 1 else abort_coord
    transient = [s for s in samples if s['balances'] not in (before, after_commit)]
    trajectory = [
        {'txn': 'commit', 'client_result': commit['client_result'],
         'coordinator_role': coordinator_role,
         'participant_roles': ['shard0', 'shard1'],
         'observer_semantics': {
             'cross_shard_snapshot': 'consistent' if oracle_cross['ok'] else 'violation',
             'non_tx_local': 'converged' if oracle_local['ok'] else 'violation',
             'non_tx_local_allowed_transient': True}},
        {'txn': 'abort', 'client_result': abort['client_result'],
         'coordinator_role': abort_coordinator_role,
         'participant_roles': ['shard0', 'shard1'],
         'observer_semantics': {
             'cross_shard_snapshot': 'consistent' if oracle_cross['ok'] else 'violation',
             'non_tx_local': 'converged' if oracle_local['ok'] else 'violation',
             'non_tx_local_allowed_transient': True}},
    ]
    return {
        'round': round_no,
        'before': before, 'after_commit': after_commit, 'after_abort': after_abort,
        'before_cross_snapshot': before_snap,
        'after_commit_cross_snapshot': after_commit_snap,
        'after_abort_cross_snapshot': after_abort_snap,
        'local_transient_samples': samples[:50],
        'local_transient_count': len(samples),
        'local_transient_observed': bool(transient),
        'local_transient_distinct': len({json.dumps(s['balances'], sort_keys=True)
                                         for s in transient}),
        'commit': commit, 'abort': abort,
        'metrics_before': metrics_before,
        'metrics_after_commit': metrics_after_commit,
        'metrics_after_abort': metrics_after_abort,
        'coordinator_docs_before': coord_before,
        'coordinator_docs_after_commit': coord_after_commit,
        'coordinator_docs_after_abort': coord_after_abort,
        'coordinator_metric_deltas': coord_roles,
        'coordinator_role': coordinator_role,
        'abort_coordinator_metric_deltas': abort_roles,
        'abort_coordinator_role': abort_coordinator_role,
        'oracle_cross_shard_snapshot': oracle_cross,
        'oracle_non_tx_local': oracle_local,
        'oracle_sharded_history': oracle_all,
        'trajectory': trajectory,
    }


def run_topology(topology, outroot, replay_rounds, run_ha10=True):
    base = outroot / 'topologies' / topology
    cluster = ShardedCluster(base, topology=topology, cache_gb=0.25)
    t0 = time.monotonic()
    result = {'topology': topology, 'base': str(base), 'processes': 0,
              'mongos_binary': str(MONGOS),
              'mongos_is_instrumented_build': MONGOS == BUILT_MONGOS,
              'mongos_reference_available': REFERENCE_MONGOS.exists()}
    monitor = None
    try:
        cluster.start()
        result['start_seconds'] = round(time.monotonic() - t0, 3)
        pids = {}
        for role, rs in (('config', cluster.config_rs),
                         ('shard0', cluster.shard0_rs),
                         ('shard1', cluster.shard1_rs)):
            pids[role] = [p.pid for p in rs.procs.values()]
        pids['mongos'] = [cluster.mongos.proc.pid]
        result['pids'] = pids
        result['processes'] = sum(len(v) for v in pids.values())
        monitor = ResourceMonitor(pids, base)
        monitor.start()
        result['health_after_start'] = health(cluster)
        t1 = time.monotonic()
        cluster.add_shards()
        cluster.setup_sharded_accounts()
        result['setup_seconds'] = round(time.monotonic() - t1, 3)
        result['chunk_map'] = cluster.chunk_map()
        result['direct_docs'] = {
            'shard0': cluster.direct_docs('shard0'),
            'shard1': cluster.direct_docs('shard1'),
        }
        result['distribution_ok'] = (
            result['direct_docs']['shard0'].get('A') is not None
            and result['direct_docs']['shard1'].get('B') is not None
            and result['direct_docs']['shard1'].get('C') is not None
            and 'B' not in result['direct_docs']['shard0']
            and 'C' not in result['direct_docs']['shard0']
            and 'A' not in result['direct_docs']['shard1'])
        client = cluster.mongos_client()
        rounds = []
        for r in range(1, replay_rounds + 1):
            rounds.append(run_round(cluster, r, client))
        result['rounds'] = rounds
        result['replay_trajectories_equal'] = len(rounds) >= 2 and all(
            r['trajectory'] == rounds[0]['trajectory'] for r in rounds[1:])
        result['replay_final_equal'] = len(rounds) >= 2 and all(
            r['after_abort'] == rounds[0]['after_abort'] for r in rounds[1:])
        result['commit_2pc_observed'] = all(
            bool(r.get('coordinator_role')) for r in rounds)
        result['abort_coordinator_created'] = all(
            bool(r.get('abort_coordinator_role')) for r in rounds)
        result['client_outcomes_ok'] = all(
            r['commit']['client_result'] == 'success'
            and r['abort']['client_result'] == 'aborted' for r in rounds)
        # Stop monitor before shutdown; keep peak values.
        monitor.stop()
        result['peak_rss_bytes_by_role'] = monitor.peak_rss
        result['peak_rss_bytes_total'] = monitor.peak_rss_total
        result['peak_disk_bytes'] = monitor.peak_disk
        result['monitor_samples'] = monitor.samples
        t2 = time.monotonic()
        profraws = cluster.stop()
        result['stop_seconds'] = round(time.monotonic() - t2, 3)
        result['profraw_counts'] = {k: len(v) for k, v in profraws.items()}
        result['residual_processes'] = [
            {'pid': pid, 'role': role} for role, plist in pids.items()
            for pid in plist if Path(f'/proc/{pid}').exists()]
        # Determine coordinator role from the first round for the full-equivalence role.
        coord = rounds[0]['coordinator_role'] if rounds else None
        if isinstance(coord, list):
            coord = coord[0] if coord else None
        coverage = {}
        for role in ('config', 'shard0', 'shard1', 'mongos'):
            binary = MONGOS if role == 'mongos' else MONGOD
            cov_dir = outroot / 'coverage' / topology / role
            full_eq = (topology == 'minimal' and role == coord)
            coverage[role] = p73_coverage.collect_role(
                role, binary, profraws.get(role, []), cov_dir,
                full_equiv=full_eq)
        result['coverage'] = coverage
        result['total_seconds'] = round(time.monotonic() - t0, 3)
        result['ok'] = bool(
            result.get('distribution_ok')
            and result.get('replay_trajectories_equal', True)
            and result.get('replay_final_equal', True)
            and result.get('client_outcomes_ok')
            and result.get('commit_2pc_observed')
            and result.get('abort_coordinator_created')
            and all(r['oracle_sharded_history'].get('ok') for r in rounds)
            and all(r['oracle_cross_shard_snapshot'].get('ok') for r in rounds)
            and all(r['oracle_non_tx_local'].get('ok') for r in rounds)
            and not result['residual_processes'])
    except Exception as e:
        result['error'] = type(e).__name__ + ': ' + str(e)
        result['ok'] = False
        try:
            if monitor is not None:
                monitor.stop()
        except Exception:
            pass
        try:
            cluster.stop()
        except Exception as e2:
            result['stop_error'] = type(e2).__name__ + ': ' + str(e2)
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--topologies', default='minimal,ha8')
    ap.add_argument('--replay-rounds', type=int, default=2)
    ap.add_argument('--output', type=Path, default=ROOT / 'runs/p73_step0')
    args = ap.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    results = []
    for topology in [x.strip() for x in args.topologies.split(',') if x.strip()]:
        print('START_TOPOLOGY', topology, flush=True)
        r = run_topology(topology, args.output, args.replay_rounds)
        results.append(r)
        (args.output / 'feasibility_summary.json').write_text(
            json.dumps({'topologies': results}, indent=2, default=str))
        print(json.dumps({'topology': topology, 'ok': r.get('ok'),
                          'processes': r.get('processes'),
                          'start': r.get('start_seconds'),
                          'setup': r.get('setup_seconds'),
                          'total': r.get('total_seconds'),
                          'distribution_ok': r.get('distribution_ok'),
                          'replay': r.get('replay_trajectories_equal'),
                          'error': r.get('error')}, ensure_ascii=False), flush=True)
    summary = {
        'phase': 'P7.3 Step 0',
        'base_commit': 'c20ff46',
        'topologies': results,
        'all_ok': all(r.get('ok') for r in results),
        'residual_processes': any(r.get('residual_processes') for r in results),
    }
    (args.output / 'feasibility_summary.json').write_text(
        json.dumps(summary, indent=2, default=str))
    print(json.dumps({'summary': str(args.output / 'feasibility_summary.json'),
                      'all_ok': summary['all_ok']}, indent=2))


if __name__ == '__main__':
    main()
