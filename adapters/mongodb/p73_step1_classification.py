#!/usr/bin/env python3
"""P7.3 Step 1 six-class branch classification (router-on-shard separated)."""
from __future__ import annotations

from pathlib import Path

from p72_coverage import (FAILPOINT_CONTEXT_TOKENS, FAILPOINT_FUNCTION_TOKENS)

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / 'upstream/mongo/src/mongo'

CLASSES = ('coordinator_core', 'participant_core', 'router_on_shard',
           'shared_recovery', 'aux', 'test_scaffold')

CLASS_DEFINITIONS = {
    'coordinator_core': '2PC coordinator state machine and coordinator persistence/recovery-facing core',
    'participant_core': 'participant transaction state machine, prepare/commit/abort commands',
    'router_on_shard': 'mongos transaction-router code embedded in shard mongod',
    'shared_recovery': 'recovery/rollback/resume paths shared across coordinator and participant roles',
    'aux': 'metrics, formatting, logging and other auxiliary helpers',
    'test_scaffold': 'failpoint lambdas/helpers and other test-only scaffolding',
}

ROUTER_PATHS = (
    's/transaction_router', 's/router_transactions_',
    's/multi_statement_transaction_requests_sender',
    'db/s/cluster_commit_transaction_cmd_d.cpp',
    'db/s/cluster_abort_transaction_cmd_d.cpp',
)
COORDINATOR_PATHS = (
    'db/s/transaction_coordinator',
    'db/s/server_transaction_coordinators_metrics',
    'db/s/single_transaction_coordinator_stats',
)
PARTICIPANT_PATHS = ('db/transaction/', 'db/commands/txn_cmds.cpp')
COORDINATOR_AUX_PATHS = (
    'db/s/server_transaction_coordinators_metrics',
    'db/s/single_transaction_coordinator_stats',
    'db/s/transaction_coordinator_metrics_observer',
)
MIXED_2PC_COMMANDS = 'db/s/txn_two_phase_commit_cmds.cpp'
SHARED_RECOVERY_TOKENS = (
    'recover', 'rollback', 'resume', 'continuecommit',
    'onrecoveryfromfailover', 'recovercommit',
)
AUX_TOKENS = (
    'operator<<', 'tostring', 'stringbuilder', 'logv2', 'stats', 'metrics',
    'observer', 'opdebug', 'profile', 'diagnostic', 'serializer', 'format',
    'serialize',
)
# Slow-transaction / slow-2PC logging helpers are auxiliary even when they
# live in coordinator, participant or router translation units.
SLOW_LOG_AUX_TOKENS = ('logslowtwophasecommit', 'logslowtransaction')

# P7.4 recalc classification audit (read-only re-review):
# - Test/failpoint helpers whose function name marks them as test-only must
#   never contribute to coordinator/participant core.
# - Coordinator stepdown/stepup and scheduler-shutdown lifecycle functions are
#   not part of the 2PC decision/prepare state machine.  The stepdown/stepup
#   handlers belong to the failover lifecycle (shared_recovery); the generic
#   AsyncWorkScheduler teardown helper is auxiliary.
TEST_SCAFFOLD_FUNCTION_TOKENS = ('fortest', 'failpoint', 'mongo_fail_point')
LIFECYCLE_SHARED_RECOVERY_TOKENS = (
    'interruptforstepdown', 'onstepdown', 'exitstepup')
LIFECYCLE_AUX_FUNCTION_TOKENS = (('asyncworkscheduler', 'shutdown'),)

# Default revision includes the P7.4 recalc corrections.  The historical P7.3
# freeze recomputation pins the pre-recalc revision so that read-only
# reproduction of the already-frozen P7.3 artifact does not silently change
# its historical counts.
CLASSIFICATION_REVISION = 'P7.4_recalc_1'
FROZEN_P7_3_REVISION = 'P7.3_frozen'


def b_path(feature):
    return feature[2:].rsplit(':', 3)[0] if isinstance(feature, str) and feature.startswith('B:') else ''


def b_line(feature):
    if isinstance(feature, str) and feature.startswith('B:'):
        parts = feature.rsplit(':', 3)
        if len(parts) == 4 and parts[1].isdigit():
            return int(parts[1])
    return None


def function_map(records):
    by_path = {}
    for rec in records:
        by_path.setdefault(rec['path'], {})[int(rec['line'])] = rec['function']
    return {p: sorted(d.items()) for p, d in by_path.items()}


def _resolve(fn_map, path, line):
    starts = fn_map.get(path)
    if not starts:
        return None, None
    best = None
    for start, name in starts:
        if start <= line:
            best = (start, name)
        else:
            break
    return best if best else (None, None)


def _source_lines(path, cache):
    if path not in cache:
        p = SRC / path
        cache[path] = p.read_text(errors='replace').splitlines() if p.exists() else []
    return cache[path]


def _context(lines, line, before=1, after=2):
    if not line:
        return ''
    lo = max(1, line - before)
    hi = min(len(lines), line + after)
    return '\n'.join(lines[lo - 1:hi]).lower()


def _is_test_scaffold(path, line, start, fn_low, lines,
                      include_recalc_tokens=True):
    # Only the failpoint-specific branch itself is test scaffolding.  A wider
    # context window incorrectly pulls adjacent normal branches (e.g. the
    # normal `if (_yielded)` in transaction_router_resource_yielder.cpp) into
    # test_scaffold.
    context = _context(lines, line, before=0, after=0)
    fn_start_context = _context(lines, start, before=5, after=0) if start else ''
    lambda_like = ('operator()' in fn_low or 'lambda' in fn_low
                   or '_zz' in fn_low)
    if (any(t in fn_low for t in FAILPOINT_FUNCTION_TOKENS)
            or (include_recalc_tokens
                and any(t in fn_low for t in TEST_SCAFFOLD_FUNCTION_TOKENS))
            or any(t in context for t in FAILPOINT_CONTEXT_TOKENS)
            or (start and lambda_like
                and any(t in fn_start_context for t in FAILPOINT_CONTEXT_TOKENS))):
        return True
    return False


def classify_feature(feature, fn_map, source_cache,
                     revision=CLASSIFICATION_REVISION):
    path = b_path(feature)
    line = b_line(feature) or 0
    start, fn = _resolve(fn_map, path, line)
    fn_low = (fn or '').lower()
    lines = _source_lines(path, source_cache)
    recalc_rules = revision != FROZEN_P7_3_REVISION
    if revision not in (CLASSIFICATION_REVISION, FROZEN_P7_3_REVISION):
        raise ValueError('unknown classification revision ' + str(revision))
    if _is_test_scaffold(path, line, start, fn_low, lines,
                         include_recalc_tokens=recalc_rules):
        return 'test_scaffold'
    if any(t in fn_low for t in SLOW_LOG_AUX_TOKENS):
        return 'aux'
    # P7.4 recalc: stepdown/stepup lifecycle paths are failover/shared-recovery
    # handling, not the coordinator decision/prepare core state machine.
    if recalc_rules:
        if any(t in fn_low for t in LIFECYCLE_SHARED_RECOVERY_TOKENS):
            return 'shared_recovery'
        if any(all(t in fn_low for t in tokens)
               for tokens in LIFECYCLE_AUX_FUNCTION_TOKENS):
            return 'aux'
    # Routed code embedded in shard mongod must never be counted as coordinator core.
    if any(path == p or path.startswith(p) for p in ROUTER_PATHS) or path.startswith('s/'):
        return 'router_on_shard'
    if any(path.startswith(p) for p in COORDINATOR_AUX_PATHS):
        return 'aux'
    if path == MIXED_2PC_COMMANDS:
        if 'preparetransaction' in fn_low:
            return 'participant_core'
        if 'coordinatecommittransaction' in fn_low or 'validateparticipants' in fn_low:
            return 'coordinator_core'
        if any(t in fn_low for t in SHARED_RECOVERY_TOKENS):
            return 'shared_recovery'
        if any(t in fn_low for t in AUX_TOKENS):
            return 'aux'
        return 'coordinator_core'
    is_coord = any(path.startswith(p) for p in COORDINATOR_PATHS)
    is_part = any(path.startswith(p) for p in PARTICIPANT_PATHS)
    if is_coord or is_part:
        if any(t in fn_low for t in SHARED_RECOVERY_TOKENS):
            return 'shared_recovery'
        if any(t in fn_low for t in AUX_TOKENS):
            return 'aux'
        return 'coordinator_core' if is_coord else 'participant_core'
    if path.startswith(('db/repl/', 'db/storage/')):
        return 'shared_recovery'
    return 'aux'


def classify_all(B, fn_map, revision=CLASSIFICATION_REVISION):
    cache = {}
    return {f: classify_feature(f, fn_map, cache, revision=revision)
            for f in sorted(B)}


def class_counts(B, fn_map, revision=CLASSIFICATION_REVISION):
    out = {c: 0 for c in CLASSES}
    for f in B:
        out[classify_feature(f, fn_map, {}, revision=revision)] += 1
    return out
