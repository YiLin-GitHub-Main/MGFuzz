#!/usr/bin/env python3
"""P7.3 Step 0: minimal sharded cluster topology for cross-shard 2PC checks."""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import time
from pathlib import Path

from pymongo import MongoClient, ReadPreference, WriteConcern
from pymongo.errors import OperationFailure, PyMongoError

from p4_replicaset import ReplicaSet

ROOT = Path(__file__).resolve().parents[2]
MONGOD = ROOT / 'upstream/mongo/bazel-bin/src/mongo/db/mongod'
BUILT_MONGOS = ROOT / 'upstream/mongo/bazel-bin/src/mongo/s/mongos'
REFERENCE_MONGOS = (
    ROOT / 'tools/mongodb/reference/'
    'mongodb-linux-x86_64-ubuntu2404-9.0.4/bin/mongos')
# Prefer the instrumented build; the bundled 9.0.4 reference mongos is an
# uninstrumented fallback used only if the build is unavailable.
MONGOS = BUILT_MONGOS if BUILT_MONGOS.exists() else REFERENCE_MONGOS
DB = 'buzzbee_p73'
COLLECTION = 'accounts'
INITIAL = {'A': 100, 'B': 100, 'C': 100}


def _port_free(port):
    with socket.socket() as s:
        return s.connect_ex(('127.0.0.1', port)) != 0


class RoleReplicaSet(ReplicaSet):
    """ReplicaSet with configsvr/shardsvr flags and role-specific profile names."""

    def __init__(self, mongod, base_dir, ports, set_name, role, configsvr=False,
                 shardsvr=False, **kwargs):
        super().__init__(mongod, base_dir, ports=ports, set_name=set_name,
                         **kwargs)
        self.role = role
        self.configsvr = configsvr
        self.shardsvr = shardsvr

    def _start_node(self, port):
        node = self.base / f'node-{port}'
        (node / 'data').mkdir(parents=True, exist_ok=True)
        (node / 'logs').mkdir(exist_ok=True)
        (node / 'coverage').mkdir(exist_ok=True)
        if not _port_free(port):
            raise RuntimeError(f'port {port} already occupied')
        env = dict(os.environ)
        env['LLVM_PROFILE_FILE'] = str(
            node / 'coverage' / f'{self.role}-{port}-%p.profraw')
        cmd = [str(self.mongod), '--dbpath', str(node / 'data'),
               '--bind_ip', '127.0.0.1', '--port', str(port),
               '--replSet', self.set_name,
               '--wiredTigerCacheSizeGB', str(self.cache_gb),
               '--logpath', str(node / 'logs' / 'mongod.log')]
        if self.configsvr:
            cmd += ['--configsvr']
        if self.shardsvr:
            cmd += ['--shardsvr']
        if self.test_commands:
            cmd += ['--setParameter', 'enableTestCommands=true']
        if self.oplog_batch_size is not None:
            cmd += ['--setParameter', f'bgSyncOplogFetcherBatchSize={self.oplog_batch_size}']
        p = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL,
                             stderr=(node / 'logs' / 'stderr.log').open('wb'),
                             start_new_session=True)
        self.procs[port] = p
        self.profraw_dirs[port] = node / 'coverage'
        return p


class MongosProcess:
    def __init__(self, binary, base_dir, port, configdb, timeout=60.0):
        self.binary = Path(binary).resolve()
        self.base = Path(base_dir).resolve()
        self.port = int(port)
        self.configdb = configdb
        self.timeout = timeout
        self.proc = None
        self.node = self.base / f'mongos-{port}'
        self.coverage = self.node / 'coverage'

    def start(self):
        (self.node / 'logs').mkdir(parents=True, exist_ok=True)
        self.coverage.mkdir(parents=True, exist_ok=True)
        if not _port_free(self.port):
            raise RuntimeError(f'mongos port {self.port} already occupied')
        env = dict(os.environ)
        env['LLVM_PROFILE_FILE'] = str(self.coverage / f'mongos-{self.port}-%p.profraw')
        cmd = [str(self.binary), '--port', str(self.port),
               '--bind_ip', '127.0.0.1', '--configdb', self.configdb,
               '--logpath', str(self.node / 'logs' / 'mongos.log')]
        self.proc = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL,
                                     stderr=(self.node / 'logs' / 'stderr.log').open('wb'),
                                     start_new_session=True)
        return self

    def client(self):
        # Long enough for addShard/moveChunk/sharding setup under concurrent load.
        return MongoClient(f'mongodb://127.0.0.1:{self.port}/',
                           serverSelectionTimeoutMS=2000, connectTimeoutMS=2000,
                           socketTimeoutMS=60000, retryWrites=False)

    def wait_ready(self, timeout=None):
        deadline = time.monotonic() + (timeout or self.timeout)
        while time.monotonic() < deadline:
            c = self.client()
            try:
                c.admin.command('ping')
                return True
            except PyMongoError:
                time.sleep(0.2)
            finally:
                c.close()
        raise TimeoutError('mongos did not answer ping')

    def stop(self, timeout=60):
        if self.proc is None:
            return []
        if self.proc.poll() is None:
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(self.proc.pid, signal.SIGKILL)
            self.proc.wait()
        return [str(x) for x in sorted(self.coverage.glob('*.profraw'))
                if x.stat().st_size > 0]


class ShardedCluster:
    def __init__(self, base_dir, topology='minimal', cache_gb=0.25,
                 command_timeout_ms=10000):
        self.base = Path(base_dir).resolve()
        self.topology = topology
        self.cache_gb = cache_gb
        self.command_timeout_ms = command_timeout_ms
        if topology == 'minimal':
            self.config_ports = [27400]
            self.shard0_ports = [27410]
            self.shard1_ports = [27420]
            self.mongos_port = 27430
        elif topology == 'ha8':
            self.config_ports = [27440]
            self.shard0_ports = [27450, 27451, 27452]
            self.shard1_ports = [27460, 27461, 27462]
            self.mongos_port = 27470
        elif topology == 'ha10':
            self.config_ports = [27480, 27481, 27482]
            self.shard0_ports = [27490, 27491, 27492]
            self.shard1_ports = [27500, 27501, 27502]
            self.mongos_port = 27510
        else:
            raise ValueError('unknown topology ' + str(topology))
        settings = {'catchUpTimeoutMillis': 0, 'chainingAllowed': False}
        self.config_rs = RoleReplicaSet(
            MONGOD, self.base / 'config', self.config_ports, 'cfg', 'config',
            configsvr=True, cache_gb=cache_gb, command_timeout_ms=command_timeout_ms,
            test_commands=True, replset_settings=settings)
        self.shard0_rs = RoleReplicaSet(
            MONGOD, self.base / 'shard0', self.shard0_ports, 'sh0', 'shard0',
            shardsvr=True, cache_gb=cache_gb, command_timeout_ms=command_timeout_ms,
            test_commands=True, replset_settings=settings)
        self.shard1_rs = RoleReplicaSet(
            MONGOD, self.base / 'shard1', self.shard1_ports, 'sh1', 'shard1',
            shardsvr=True, cache_gb=cache_gb, command_timeout_ms=command_timeout_ms,
            test_commands=True, replset_settings=settings)
        configdb = 'cfg/' + ','.join(f'127.0.0.1:{p}' for p in self.config_ports)
        self.mongos = MongosProcess(MONGOS, self.base, self.mongos_port, configdb)

    def start(self):
        self.base.mkdir(parents=True, exist_ok=True)
        self.config_rs.start(); self.config_rs.wait_ready()
        self.config_rs.initiate(); self.config_rs.wait_stable(timeout=90)
        for rs in (self.shard0_rs, self.shard1_rs):
            rs.start(); rs.wait_ready(); rs.initiate(); rs.wait_stable(timeout=90)
        self.mongos.start(); self.mongos.wait_ready(timeout=90)
        return self

    def mongos_client(self):
        return self.mongos.client()

    def add_shards(self):
        c = self.mongos_client()
        try:
            for name, rs in (('sh0', self.shard0_rs), ('sh1', self.shard1_rs)):
                hosts = ','.join(f'127.0.0.1:{p}' for p in rs.ports)
                try:
                    c.admin.command('addShard', f'{name}/{hosts}', name=name)
                except OperationFailure as e:
                    if 'already exists' not in str(e):
                        raise
            # Wait until both shards are in config.shards.
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                names = {d['_id'] for d in c['config']['shards'].find({})}
                if {'sh0', 'sh1'} <= names:
                    return
                time.sleep(0.2)
            raise TimeoutError('shards were not registered')
        finally:
            c.close()

    def setup_sharded_accounts(self):
        c = self.mongos_client()
        s = c.start_session()
        try:
            c.admin.command('enableSharding', DB)
            try:
                c.admin.command('shardCollection', f'{DB}.{COLLECTION}',
                                key={'_id': 1})
            except OperationFailure as e:
                if 'already sharded' not in str(e):
                    raise
            c[DB][COLLECTION].with_options(
                write_concern=WriteConcern(w='majority')).insert_many(
                [{'_id': k, 'balance': v} for k, v in INITIAL.items()], session=s)
            # Split at B, then place A on sh0 and B/C on sh1.
            try:
                c.admin.command('split', f'{DB}.{COLLECTION}', middle={'_id': 'B'})
            except OperationFailure as e:
                if 'already exists' not in str(e) and 'need to split' not in str(e):
                    raise
            for find, target in (({'_id': 'A'}, 'sh0'), ({'_id': 'B'}, 'sh1')):
                try:
                    c.admin.command('moveChunk', f'{DB}.{COLLECTION}',
                                    find=find, to=target, _waitForDelete=True)
                except OperationFailure as e:
                    if 'already' not in str(e).lower() and 'same shard' not in str(e).lower():
                        raise
            c.admin.command('flushRouterConfig')
        finally:
            try: s.end_session()
            except Exception: pass
            c.close()

    def primary_ports(self):
        return {
            'config': self.config_rs.primary_port(),
            'shard0': self.shard0_rs.primary_port(),
            'shard1': self.shard1_rs.primary_port(),
        }

    def chunk_map(self):
        c = self.config_rs.client_to(self.config_rs.primary_port())
        try:
            coll = c['config']['collections'].find_one({'_id': f'{DB}.{COLLECTION}'})
            if not coll:
                return []
            rows = list(c['config']['chunks'].find({'uuid': coll['uuid']}))
            out = []
            for d in rows:
                out.append({
                    'min': json.loads(json.dumps(d.get('min'), default=str)),
                    'max': json.loads(json.dumps(d.get('max'), default=str)),
                    'shard': d.get('shard'), 'version': d.get('lastmod'),
                })
            return out
        finally:
            c.close()

    def direct_docs(self, role):
        rs = self.shard0_rs if role == 'shard0' else self.shard1_rs
        p = rs.primary_port()
        c = MongoClient(f'mongodb://127.0.0.1:{p}/?directConnection=true',
                        serverSelectionTimeoutMS=1000, connectTimeoutMS=1000,
                        socketTimeoutMS=5000, retryWrites=False)
        s = c.start_session()
        try:
            docs = list(c[DB][COLLECTION].find({}, session=s).sort('_id', 1))
            return {d['_id']: d['balance'] for d in docs}
        finally:
            try: s.end_session()
            except Exception: pass
            c.close()

    def stop(self):
        grouped = {}
        mongos_profiles = self.mongos.stop()
        grouped['mongos'] = mongos_profiles
        for name, rs in (('config', self.config_rs), ('shard0', self.shard0_rs),
                         ('shard1', self.shard1_rs)):
            profraws = rs.stop()
            grouped[name] = [f for vals in profraws.values() for f in vals]
        return grouped
