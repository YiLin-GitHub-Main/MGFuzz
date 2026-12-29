#!/usr/bin/env python3
"""P4 three-node MongoDB replica set orchestration + stepDown event injection.

All three mongod processes run on localhost (ports 27117/27118/27119) with the
frozen, instrumented P3 binary. Each node gets its own data dir, log and
LLVM_PROFILE_FILE so per-node source coverage can be collected on shutdown.
"""
import json, os, signal, socket, subprocess, time
from pathlib import Path

try:
    from pymongo import MongoClient, ReadPreference
    from pymongo.errors import OperationFailure, PyMongoError
except ImportError:  # executor-side import (driver venv has pymongo)
    MongoClient = None


class ReplicaSet:
    def __init__(self, mongod, base_dir, ports=(27117, 27118, 27119),
                 set_name='rs0', cache_gb=0.5, command_timeout_ms=3000,
                 startup_timeout=60.0, test_commands=False, oplog_batch_size=None,
                 replset_settings=None):
        self.mongod = Path(mongod).resolve()
        self.base = Path(base_dir).resolve()
        self.ports = list(ports)
        self.set_name = set_name
        self.cache_gb = cache_gb
        self.command_timeout_ms = command_timeout_ms
        self.startup_timeout = startup_timeout
        self.test_commands = test_commands
        self.oplog_batch_size = oplog_batch_size
        self.replset_settings = dict(replset_settings or {})
        self.procs = {}
        self.profraw_dirs = {}

    # ---- lifecycle ----
    def _start_node(self, port):
        node = self.base / f'node-{port}'
        (node / 'data').mkdir(parents=True, exist_ok=True)
        (node / 'logs').mkdir(exist_ok=True)
        (node / 'coverage').mkdir(exist_ok=True)
        with socket.socket() as s:
            if s.connect_ex(('127.0.0.1', port)) == 0:
                raise RuntimeError(f'port {port} already occupied')
        env = dict(os.environ)
        env['LLVM_PROFILE_FILE'] = str(node / 'coverage' / f'mongod-{port}-%p.profraw')
        cmd = [str(self.mongod), '--dbpath', str(node / 'data'),
               '--bind_ip', '127.0.0.1', '--port', str(port),
               '--replSet', self.set_name,
               '--wiredTigerCacheSizeGB', str(self.cache_gb),
               '--setParameter', 'diagnosticDataCollectionEnabled=false',
               '--logpath', str(node / 'logs' / 'mongod.log')]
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

    def start(self):
        self.base.mkdir(parents=True, exist_ok=True)
        for port in self.ports:
            self._start_node(port)
        return self

    def restart_node(self, port):
        """Restart a previously killed member from the same dbpath."""
        return self._start_node(port)

    def wait_ready(self, timeout=None):
        timeout = timeout or self.startup_timeout
        deadline = time.monotonic() + timeout
        for port in self.ports:
            c = MongoClient(f'mongodb://127.0.0.1:{port}/?directConnection=true',
                            serverSelectionTimeoutMS=300, connectTimeoutMS=300)
            try:
                while True:
                    if time.monotonic() > deadline:
                        raise TimeoutError(f'node {port} did not answer ping')
                    try:
                        c.admin.command('ping')
                        break
                    except PyMongoError:
                        time.sleep(0.1)
            finally:
                c.close()
        return self

    def initiate(self, timeout=90):
        seed = MongoClient(f'mongodb://127.0.0.1:{self.ports[0]}/?directConnection=true',
                           serverSelectionTimeoutMS=500, connectTimeoutMS=500)
        config = {'_id': self.set_name,
                  'members': [{'_id': i, 'host': f'127.0.0.1:{p}'}
                              for i, p in enumerate(self.ports)]}
        if self.replset_settings:
            config['settings'] = self.replset_settings
        try:
            try:
                seed.admin.command('replSetInitiate', config)
            except OperationFailure as e:
                if 'already initialized' not in str(e):
                    raise
        finally:
            seed.close()
        return self.wait_primary(timeout)

    def client(self, direct=False, read_preference=None):
        hosts = ','.join(f'127.0.0.1:{p}' for p in self.ports)
        if direct:
            uri = f'mongodb://127.0.0.1:{self.ports[0]}/?directConnection=true'
        else:
            uri = f'mongodb://{hosts}/?replicaSet={self.set_name}'
        kw = dict(serverSelectionTimeoutMS=1000, connectTimeoutMS=1000,
                  socketTimeoutMS=self.command_timeout_ms, retryWrites=False)
        if read_preference:
            kw['read_preference'] = read_preference
        return MongoClient(uri, **kw)

    def client_to(self, port, read_preference=None):
        """Direct client to a specific member (primary or secondary)."""
        kw = dict(serverSelectionTimeoutMS=1000, connectTimeoutMS=1000,
                  socketTimeoutMS=self.command_timeout_ms, retryWrites=False)
        if read_preference:
            kw['read_preference'] = read_preference
        return MongoClient(f'mongodb://127.0.0.1:{port}/?directConnection=true', **kw)

    def _hello(self, port):
        c = MongoClient(f'mongodb://127.0.0.1:{port}/?directConnection=true',
                        serverSelectionTimeoutMS=300, connectTimeoutMS=300)
        try:
            return c.admin.command('hello')
        except PyMongoError as e:
            return {'error': str(e)}
        finally:
            c.close()

    def wait_primary(self, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for port in self.ports:
                h = self._hello(port)
                if h.get('isWritablePrimary') or h.get('ismaster'):
                    return port
            time.sleep(0.2)
        raise TimeoutError('no primary elected')

    def primary_port(self):
        for port in self.ports:
            h = self._hello(port)
            if h.get('isWritablePrimary') or h.get('ismaster'):
                return port
        return None

    def state(self):
        c = self.client()
        try:
            status = c.admin.command('replSetGetStatus')
            members = [{'id': m.get('_id'), 'name': m.get('name'),
                        'state': m.get('stateStr'), 'health': m.get('health')}
                       for m in status.get('members', [])]
            primary = next((m['name'] for m in members if m['state'] == 'PRIMARY'), None)
            secondaries = [m['name'] for m in members if m['state'] == 'SECONDARY']
            return {'ok': True, 'primary': primary, 'secondaries': secondaries,
                    'members': members, 'ts': time.time()}
        except PyMongoError as e:
            return {'ok': False, 'error': type(e).__name__ + ': ' + str(e),
                    'ts': time.time()}
        finally:
            c.close()

    def wait_stable(self, timeout=90, need_secondaries=None):
        """Wait for a primary plus (optionally) N healthy secondaries."""
        if need_secondaries is None:
            need_secondaries = len(self.ports) - 1
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            st = self.state()
            last = st
            if st.get('ok') and st.get('primary') and len(st.get('secondaries', [])) >= need_secondaries:
                return st
            time.sleep(0.3)
        raise TimeoutError(f'replica set did not stabilize: {last}')

    def verify_replication(self, db='buzzbee_p4', collection='replcheck', timeout=30):
        """Write on primary, read on a secondary, clean up."""
        marker = f'p4-{time.time_ns()}'
        pc = self.client()
        try:
            pc[db][collection].insert_one({'_id': marker, 'ok': True})
        finally:
            pc.close()
        sc = self.client(read_preference=ReadPreference.SECONDARY)
        deadline = time.monotonic() + timeout
        try:
            while time.monotonic() < deadline:
                doc = sc[db][collection].find_one({'_id': marker})
                if doc and doc.get('ok'):
                    return {'ok': True, 'marker': marker}
                time.sleep(0.2)
            return {'ok': False, 'marker': marker, 'error': 'secondary did not observe write'}
        finally:
            sc.close()

    def replication_lag(self):
        """Return per-secondary optime lag in seconds relative to the primary."""
        c = self.client()
        try:
            status = c.admin.command('replSetGetStatus')
            primary = next((m for m in status.get('members', [])
                            if m.get('stateStr') == 'PRIMARY'), None)
            if primary is None or not primary.get('optimeDate'):
                return {'ok': False, 'error': 'no primary optime'}
            pdate = primary['optimeDate']
            lags = {}
            for m in status.get('members', []):
                if m.get('stateStr') == 'SECONDARY':
                    d = m.get('optimeDate')
                    lags[m.get('name')] = (round((pdate - d).total_seconds(), 3)
                                           if d is not None else None)
            return {'ok': True, 'primary': primary.get('name'), 'lags': lags}
        except PyMongoError as e:
            return {'ok': False, 'error': type(e).__name__ + ': ' + str(e)}
        finally:
            c.close()

    def wait_caught_up(self, max_lag_seconds=1.0, timeout=30):
        """Wait until every secondary's optime lag is <= max_lag_seconds."""
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = self.replication_lag()
            if last.get('ok') and last.get('lags'):
                vals = list(last['lags'].values())
                if all(v is not None and v <= max_lag_seconds for v in vals):
                    return last
            time.sleep(0.2)
        return last

    def stepdown(self, seconds=5, force=True):
        """Inject stepDown on the current primary and classify the outcome."""
        before = self.primary_port()
        if before is None:
            return {'result': 'error', 'error': 'no primary before stepDown',
                    'target': None, 'before': self.state(), 'after': self.state()}
        c = MongoClient(f'mongodb://127.0.0.1:{before}/?directConnection=true',
                        serverSelectionTimeoutMS=500, connectTimeoutMS=500)
        t0 = time.monotonic()
        err = None
        try:
            c.admin.command({'replSetStepDown': seconds, 'force': force})
        except PyMongoError as e:
            err = type(e).__name__ + ': ' + str(e)
        finally:
            c.close()
        saw_diff = False
        saw_same_again = False
        after_port = None
        deadline = time.monotonic() + max(20, seconds + 20)
        while time.monotonic() < deadline:
            after_port = self.primary_port()
            if after_port is not None and after_port != before:
                saw_diff = True
                break
            if after_port == before:
                saw_same_again = True
                # give the set a short grace period, then stop early on self re-election
                if time.monotonic() - t0 > seconds + 3:
                    break
            time.sleep(0.2)
        wait = time.monotonic() - t0
        if saw_diff:
            outcome = 'recovered'
        elif saw_same_again:
            outcome = 'same_primary_reelected'
        elif after_port is None:
            outcome = 'no_primary'
        else:
            outcome = 'no_new_primary'
        result = {'target': f'127.0.0.1:{before}',
                  'new_primary': None if after_port is None else f'127.0.0.1:{after_port}',
                  'wait_seconds': round(wait, 3),
                  'stepdown_error': err,
                  'result': outcome}
        try:
            result['after'] = self.wait_stable(timeout=30)
        except TimeoutError as e:
            result['after'] = {'ok': False, 'error': str(e)}
            result['result'] = 'unstable'
        return result

    def stop_node(self, port, timeout=60):
        """Gracefully stop a single member (SIGTERM + wait)."""
        p = self.procs.get(port)
        if p is None:
            return None
        if p.poll() is None:
            try:
                os.killpg(p.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        try:
            p.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            p.wait()
        return p.returncode

    def wait_node_ready(self, port, timeout=None):
        timeout = timeout or self.startup_timeout
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            h = self._hello(port)
            if not h.get('error'):
                return True
            time.sleep(0.2)
        return False

    def stop(self, timeout=60):
        """SIGTERM all nodes, wait, return per-node profraw paths."""
        for port, p in self.procs.items():
            if p.poll() is None:
                try:
                    os.killpg(p.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
        for port, p in self.procs.items():
            try:
                p.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid, signal.SIGKILL)
                p.wait()
        profraws = {}
        for port, cov in self.profraw_dirs.items():
            profraws[port] = [str(x) for x in sorted(cov.glob('*.profraw'))
                              if x.stat().st_size > 0]
        return profraws

    def returncodes(self):
        return {port: p.returncode for port, p in self.procs.items()}
