#!/usr/bin/env python3
"""P7.1 operation-history schema, abstract protocol-state recorder, and semantic oracles.

Pure module: no server connection and no coverage/DB side effects.
"""
from __future__ import annotations

import hashlib
import json
from typing import Any

CLIENT_RESULTS = ('success', 'failure', 'unknown')
LOGICAL_OPS = ('insert', 'update', 'delete', 'findAndModify', 'negative_control')
PRIMARY_ROLE_CHANGES = ('same_primary', 'stepped_down', 'rolled_back')
SESSION_TXN_STATES = ('none', 'recorded_on_primary', 'replicated_majority',
                      'invalidated_stepup', 'rolled_back_restored')
CLIENT_OUTCOMES = ('success', 'failure', 'unknown', 'retried_idempotent',
                   'retried_reexecuted')
STATE_KEYS = ('primary_role_change', 'session_txn_state', 'client_outcome')
FORBIDDEN_STATE_TOKENS = ('timestamp', 'ts', 'uuid', 'term', 'time')


def validate_history_entry(entry: dict[str, Any]) -> None:
    required = ('operation_id', 'retry_of', 'session_id', 'txn_number',
                'stmt_ids', 'logical_op', 'invoke_ts', 'return_ts',
                'target_node', 'term_before', 'term_after', 'client_result',
                'error_code', 'error_name', 'reply_summary')
    missing = [k for k in required if k not in entry]
    if missing:
        raise ValueError('history entry missing: ' + ', '.join(missing))
    if entry['client_result'] not in CLIENT_RESULTS:
        raise ValueError('client_result must be one of ' + str(CLIENT_RESULTS))
    if entry['logical_op'] not in LOGICAL_OPS:
        raise ValueError('logical_op must be one of ' + str(LOGICAL_OPS))
    if entry['retry_of'] is not None and not isinstance(entry['retry_of'], str):
        raise ValueError('retry_of must be null or a string')
    if not isinstance(entry['stmt_ids'], list) or not all(
            isinstance(x, int) for x in entry['stmt_ids']):
        raise ValueError('stmt_ids must be a list of ints')
    if not isinstance(entry['txn_number'], int):
        raise ValueError('txn_number must be int')
    # Optional effect_doc_ids is used by O2; validate if present.
    if 'effect_doc_ids' in entry and not isinstance(entry['effect_doc_ids'], list):
        raise ValueError('effect_doc_ids must be a list')


def make_history_entry(*, operation_id, retry_of, session_id, txn_number,
                       stmt_ids, logical_op, invoke_ts, return_ts, target_node,
                       term_before, term_after, client_result, error_code=None,
                       error_name=None, reply_summary=None, effect_doc_ids=None,
                       **extra) -> dict[str, Any]:
    entry = dict(
        operation_id=operation_id, retry_of=retry_of, session_id=session_id,
        txn_number=txn_number, stmt_ids=list(stmt_ids), logical_op=logical_op,
        invoke_ts=invoke_ts, return_ts=return_ts, target_node=target_node,
        term_before=term_before, term_after=term_after,
        client_result=client_result, error_code=error_code,
        error_name=error_name, reply_summary=reply_summary,
        effect_doc_ids=list(effect_doc_ids or []))
    entry.update(extra)
    validate_history_entry(entry)
    return entry


def make_state(primary_role_change='same_primary', session_txn_state='none',
               client_outcome='unknown') -> dict[str, str]:
    state = {'primary_role_change': primary_role_change,
             'session_txn_state': session_txn_state,
             'client_outcome': client_outcome}
    validate_state(state)
    return state


def validate_state(state: dict[str, Any]) -> None:
    if set(state) != set(STATE_KEYS):
        raise ValueError('state keys must be exactly ' + str(STATE_KEYS))
    if state['primary_role_change'] not in PRIMARY_ROLE_CHANGES:
        raise ValueError('invalid primary_role_change')
    if state['session_txn_state'] not in SESSION_TXN_STATES:
        raise ValueError('invalid session_txn_state')
    if state['client_outcome'] not in CLIENT_OUTCOMES:
        raise ValueError('invalid client_outcome')
    # Guard against accidentally putting raw timestamps/UUID/term values into state keys.
    for key, value in state.items():
        if any(tok in str(key).lower() for tok in FORBIDDEN_STATE_TOKENS):
            raise ValueError('forbidden raw token in state key: ' + str(key))
        if value is None:
            raise ValueError('state values must not be null')


def transition(from_state, action, to_state):
    validate_state(from_state); validate_state(to_state)
    return {'from': from_state, 'action': action, 'to': to_state}


def _violation(oracle, messages, details=None):
    return {'oracle': oracle, 'ok': not messages,
            'violations': list(messages), 'details': details or {}}


def oracle_o1(node_snapshots: dict[str, Any]) -> dict[str, Any]:
    """O1: collection list/UUID/doc hash/indexes identical on all three nodes."""
    msgs = []
    nodes = sorted(node_snapshots)
    if len(nodes) < 3:
        msgs.append(f'expected 3 nodes, got {len(nodes)}')
    if not nodes:
        msgs.append('no node snapshots')
        return _violation('O1', msgs)
    first = node_snapshots[nodes[0]]
    for node in nodes[1:]:
        if node_snapshots[node] != first:
            msgs.append(f'node {node} snapshot differs from node {nodes[0]}')
    # Ensure required snapshot fields exist and are comparable.
    for node, colls in node_snapshots.items():
        for coll, body in colls.items():
            for field in ('uuid', 'docs_sha256', 'indexes'):
                if field not in body:
                    msgs.append(f'{node}.{coll} missing {field}')
    return _violation('O1', msgs, {'nodes': nodes})


def oracle_o2(history: list[dict[str, Any]], final_doc_ids: list[Any]) -> dict[str, Any]:
    """O2: every confirmed-success legal logical write has a final effect."""
    msgs = []
    final = set(final_doc_ids)
    for entry in history:
        if entry['logical_op'] == 'negative_control' or entry['client_result'] != 'success':
            continue
        for doc_id in entry.get('effect_doc_ids', []):
            if doc_id not in final:
                msgs.append(f"success operation {entry['operation_id']} effect doc {doc_id!r} missing")
    return _violation('O2', msgs, {'final_doc_count': len(final)})


def oracle_o3(expected_effect: dict[str, Any], observed_effect: dict[str, Any],
              oplog_stmt_counts: dict[str, int], expected_stmt_ids: list[int]) -> dict[str, Any]:
    """O3: expected business effect and one oplog application per valid stmtId."""
    msgs = []
    if expected_effect != observed_effect:
        msgs.append(f'effect mismatch: expected={expected_effect} observed={observed_effect}')
    for stmt in expected_stmt_ids:
        key = str(stmt)
        count = oplog_stmt_counts.get(key, oplog_stmt_counts.get(stmt, 0))
        if count != 1:
            msgs.append(f'oplog count for stmtId {stmt} is {count}, expected 1')
    # Any unexpected extra stmt count is also a violation (zero expected means no effect).
    for key, count in sorted(oplog_stmt_counts.items(), key=lambda kv: str(kv[0])):
        if int(key) not in expected_stmt_ids and count:
            msgs.append(f'unexpected oplog stmtId {key} count={count}')
    return _violation('O3', msgs, {'expected_effect': expected_effect,
                                   'observed_effect': observed_effect,
                                   'oplog_stmt_counts': oplog_stmt_counts})


def oracle_o_image(retry_value: Any, final_doc: Any, image_entries: list[dict[str, Any]],
                   txn_number: int, image_kind: str, expected_image: Any) -> dict[str, Any]:
    """O_image: retry reply/final doc/image entry are aligned for findAndModify retry."""
    msgs = []
    if retry_value != expected_image:
        msgs.append(f'retry value {retry_value!r} != expected image {expected_image!r}')
    if final_doc != expected_image:
        msgs.append(f'final doc {final_doc!r} != expected image {expected_image!r}')
    matching = [im for im in image_entries
                if int(im.get('txnNum', -1)) == int(txn_number)
                and im.get('imageKind') == image_kind]
    if not matching:
        msgs.append(f'no image_collection entry with txnNum={txn_number}, imageKind={image_kind}')
    else:
        if not any(im.get('image') == expected_image for im in matching):
            msgs.append('image_collection image content does not equal expected image')
        if not any('ts' in im and im.get('ts') is not None for im in matching):
            msgs.append('matching image_collection entry has no timestamp alignment field')
    return _violation('O_image', msgs, {'txn_number': txn_number,
                                        'matching_images': len(matching)})


def oracle_o_neg(control_results: list[dict[str, Any]],
                 pre_snapshot: Any, post_snapshot: Any,
                 oplog_delta: int, session_delta: int = 0) -> dict[str, Any]:
    """O_neg: negative controls return InvalidOptions and have zero side effects."""
    msgs = []
    for r in control_results:
        if r.get('error_name') != 'InvalidOptions' and r.get('error_code') != 2:
            msgs.append(f"control {r.get('name')} did not return InvalidOptions: {r}")
    if pre_snapshot != post_snapshot:
        msgs.append('negative controls changed collection snapshot')
    if oplog_delta != 0:
        msgs.append(f'negative controls wrote oplog entries: delta={oplog_delta}')
    if session_delta != 0:
        msgs.append(f'negative controls wrote config.transactions entries: delta={session_delta}')
    return _violation('O_neg', msgs, {'oplog_delta': oplog_delta,
                                        'session_delta': session_delta})


def oracle_unknown_unretried(history: list[dict[str, Any]], final_effect_count: int) -> dict[str, Any]:
    """Supplementary invariant: a single unknown with no retry is legal for 0 or 1 effects."""
    msgs = []
    unknowns = [h for h in history if h.get('client_result') == 'unknown']
    if len(history) != 1 or len(unknowns) != 1:
        msgs.append('requires exactly one history entry with client_result=unknown and no retry')
    if final_effect_count not in (0, 1):
        msgs.append(f'final effect count {final_effect_count} is not 0 or 1')
    return _violation('unknown_unretried', msgs, {'final_effect_count': final_effect_count})


# ---------------------------------------------------------------------------
# P7.2 multi-document transaction schema and business reference model oracles.
# Backward-compatible: existing P7.1 functions above are unchanged.
# ---------------------------------------------------------------------------

TXN_OUTCOMES = ('committed', 'aborted', 'unknown')
TXN_RESOLUTIONS = ('committed', 'aborted', 'unknown')
TXN_HISTORY_KEYS = ('txn_id', 'lsid_uuid', 'txnNumber', 'from_acct', 'to_acct',
                    'amount', 'operations', 'commit_outcome', 'observer_snapshots')


def validate_txn_history_entry(entry: dict[str, Any]) -> None:
    missing = [k for k in TXN_HISTORY_KEYS if k not in entry]
    if missing:
        raise ValueError('transaction history entry missing: ' + ', '.join(missing))
    if entry['commit_outcome'] not in TXN_OUTCOMES:
        raise ValueError('commit_outcome must be one of ' + str(TXN_OUTCOMES))
    if entry.get('resolution') is not None and entry['resolution'] not in TXN_RESOLUTIONS:
        raise ValueError('resolution must be one of ' + str(TXN_RESOLUTIONS))
    if not isinstance(entry['txnNumber'], int):
        raise ValueError('txnNumber must be int')
    if not isinstance(entry['amount'], (int, float)):
        raise ValueError('amount must be numeric')
    if not isinstance(entry['operations'], list):
        raise ValueError('operations must be a list')
    if not isinstance(entry['observer_snapshots'], list):
        raise ValueError('observer_snapshots must be a list')
    for key in ('txn_id', 'lsid_uuid', 'from_acct', 'to_acct'):
        if not isinstance(entry[key], str) or not entry[key]:
            raise ValueError(key + ' must be a non-empty string')


def make_txn_history_entry(*, txn_id, lsid_uuid, txnNumber, from_acct, to_acct,
                           amount, operations=None, commit_outcome,
                           observer_snapshots=None, resolution=None,
                           **extra) -> dict[str, Any]:
    entry = {
        'txn_id': txn_id, 'lsid_uuid': lsid_uuid, 'txnNumber': txnNumber,
        'from_acct': from_acct, 'to_acct': to_acct, 'amount': amount,
        'operations': list(operations or []), 'commit_outcome': commit_outcome,
        'observer_snapshots': list(observer_snapshots or []),
        'resolution': resolution,
    }
    entry.update(extra)
    validate_txn_history_entry(entry)
    return entry


def _norm_balances(balances: dict[str, Any]) -> dict[str, int]:
    return {str(k): int(v) for k, v in balances.items()}


def _apply_transfer(balances: dict[str, int], txn: dict[str, Any]) -> dict[str, int]:
    out = dict(balances)
    amount = int(txn['amount'])
    out[txn['from_acct']] = out.get(txn['from_acct'], 0) - amount
    out[txn['to_acct']] = out.get(txn['to_acct'], 0) + amount
    return out


def _outcome(txn: dict[str, Any], use_resolution: bool = False) -> str:
    out = txn.get('commit_outcome', 'unknown')
    if use_resolution and out == 'unknown' and txn.get('resolution') in (
            'committed', 'aborted'):
        return txn['resolution']
    return out


def _enumerate_reachable(initial: dict[str, int], transactions: list[dict[str, Any]],
                         use_resolution: bool = False) -> list[dict[str, Any]]:
    choices = []
    for txn in transactions:
        out = _outcome(txn, use_resolution)
        if out == 'committed':
            choices.append([(txn['txn_id'], True)])
        elif out == 'aborted':
            choices.append([(txn['txn_id'], False)])
        elif out == 'unknown':
            choices.append([(txn['txn_id'], False), (txn['txn_id'], True)])
        else:
            raise ValueError('invalid transaction outcome: ' + str(out))
    out = []
    for combo in __import__('itertools').product(*choices):
        applied = {tid for tid, flag in combo if flag}
        balances = dict(initial)
        for txn in transactions:
            if txn['txn_id'] in applied:
                balances = _apply_transfer(balances, txn)
        out.append({'applied_txn_ids': sorted(applied), 'balances': balances})
    return out


def reference_model_reachable(initial_balances: dict[str, Any],
                              transactions: list[dict[str, Any]],
                              use_resolution: bool = False) -> dict[str, Any]:
    """Enumerate the reference model's reachable final balance vectors.

    committed is applied exactly once, aborted zero times, unknown either zero
    or one time.  When use_resolution=True a resolved unknown is constrained to
    its resolution (used by O4/O_history after an idempotent retry converges).
    """
    initial = _norm_balances(initial_balances)
    enumerations = _enumerate_reachable(initial, transactions, use_resolution)
    vectors = {}
    for e in enumerations:
        key = tuple(sorted(e['balances'].items()))
        vectors[key] = e['balances']
    return {
        'initial_balances': initial,
        'initial_total': sum(initial.values()),
        'use_resolution': use_resolution,
        'reachable_vectors': [vectors[k] for k in sorted(vectors)],
        'enumerations': enumerations,
    }


def _all_subset_vectors(initial: dict[str, int],
                        transactions: list[dict[str, Any]]) -> list[dict[str, int]]:
    out = []
    for mask in range(1 << len(transactions)):
        balances = dict(initial)
        for i, txn in enumerate(transactions):
            if mask & (1 << i):
                balances = _apply_transfer(balances, txn)
        if balances not in out:
            out.append(balances)
    return out


def _collect_observer_snapshots(transactions: list[dict[str, Any]],
                                observer_snapshots: list[dict[str, Any]] | None = None):
    if observer_snapshots is not None:
        return list(observer_snapshots)
    out = []
    for txn in transactions:
        out.extend(txn.get('observer_snapshots') or [])
    return out


def _in_vectors(vector: dict[str, int], vectors: list[dict[str, int]]) -> bool:
    return vector in vectors


def oracle_o4_atomicity(initial_balances: dict[str, Any],
                        final_balances: dict[str, Any],
                        transactions: list[dict[str, Any]],
                        observer_snapshots: list[dict[str, Any]] | None = None
                        ) -> dict[str, Any]:
    """O4: whole-transaction atomicity, no aborted residue, no dirty reads."""
    msgs = []
    initial = _norm_balances(initial_balances)
    final = _norm_balances(final_balances)
    # Resolved unknowns are constrained to their retry convergence outcome.
    model = reference_model_reachable(initial, transactions, use_resolution=True)
    if not _in_vectors(final, model['reachable_vectors']):
        msgs.append(f'final balances {final} are not reachable by whole '
                    f'transactions under their outcomes')
    all_subset = _all_subset_vectors(initial, transactions)
    total = sum(initial.values())
    snaps = _collect_observer_snapshots(transactions, observer_snapshots)
    for i, snap in enumerate(snaps):
        sb = _norm_balances(snap.get('balances') or {})
        if sum(sb.values()) != total:
            msgs.append(f'observer snapshot {i} total {sum(sb.values())} != {total}')
        if not _in_vectors(sb, all_subset):
            msgs.append(f'observer snapshot {i} is a partial/non-atomic state: {sb}')
    return _violation('O4', msgs, {
        'final_balances': final,
        'reachable_with_resolution': model['reachable_vectors'],
        'observer_snapshot_count': len(snaps),
    })


def oracle_o5_conservation(initial_balances: dict[str, Any],
                           final_balances: dict[str, Any],
                           transactions: list[dict[str, Any]] | None = None,
                           observer_snapshots: list[dict[str, Any]] | None = None
                           ) -> dict[str, Any]:
    """O5: initial, final, and every legal concurrent snapshot total is constant."""
    msgs = []
    initial = _norm_balances(initial_balances)
    final = _norm_balances(final_balances)
    total = sum(initial.values())
    if sum(final.values()) != total:
        msgs.append(f'final total {sum(final.values())} != initial total {total}')
    snaps = _collect_observer_snapshots(transactions or [], observer_snapshots)
    for i, snap in enumerate(snaps):
        sb = _norm_balances(snap.get('balances') or {})
        if sum(sb.values()) != total:
            msgs.append(f'observer snapshot {i} total {sum(sb.values())} != {total}')
    return _violation('O5', msgs, {
        'initial_total': total, 'final_total': sum(final.values()),
        'observer_snapshot_count': len(snaps),
    })


def oracle_o_ref_model(initial_balances: dict[str, Any],
                       final_balances: dict[str, Any],
                       transactions: list[dict[str, Any]],
                       observer_snapshots: list[dict[str, Any]] | None = None
                       ) -> dict[str, Any]:
    """O4/O5 plus the independent 3-account business reference model."""
    o4 = oracle_o4_atomicity(initial_balances, final_balances, transactions,
                             observer_snapshots)
    o5 = oracle_o5_conservation(initial_balances, final_balances,
                                transactions, observer_snapshots)
    model = reference_model_reachable(initial_balances, transactions,
                                      use_resolution=False)
    final = _norm_balances(final_balances)
    msgs = []
    if not _in_vectors(final, model['reachable_vectors']):
        msgs.append(f'final balances {final} miss reference-model reachable set '
                    f'{model["reachable_vectors"]}')
    msgs.extend('O4: ' + m for m in o4['violations'])
    msgs.extend('O5: ' + m for m in o5['violations'])
    return _violation('O_ref_model', msgs, {
        'final_balances': final,
        'reference_model': model,
        'O4': o4, 'O5': o5,
    })


def oracle_o_history(initial_balances: dict[str, Any],
                     final_balances: dict[str, Any],
                     transactions: list[dict[str, Any]],
                     observer_snapshots: list[dict[str, Any]] | None = None
                     ) -> dict[str, Any]:
    """O_history: explicit committed/aborted effects and unknown convergence."""
    msgs = []
    initial = _norm_balances(initial_balances)
    final = _norm_balances(final_balances)
    abort_retry_checks = []
    for txn in transactions:
        if txn.get('commit_outcome') == 'unknown':
            if txn.get('resolution') not in ('committed', 'aborted'):
                msgs.append(f"unknown transaction {txn.get('txn_id')} did not "
                            f"converge to a unique committed/aborted outcome")
        # Idempotent abortTransaction retry is expected to converge with
        # NoSuchTransaction (251) and the explicit "has been aborted" message.
        # Any other code or message must not be accepted as convergence.
        for op in txn.get('operations') or []:
            command = str(op.get('command', ''))
            if 'abortTransaction' in command and 'retry' in command.lower():
                code = op.get('error_code')
                detail = json.dumps(op.get('reply_summary') or {}, default=str)
                ok = (code == 251 and 'has been aborted' in detail)
                abort_retry_checks.append({
                    'txn_id': txn.get('txn_id'), 'command': command,
                    'error_code': code, 'error_name': op.get('error_name'),
                    'has_aborted_message': 'has been aborted' in detail,
                    'ok': ok,
                })
                if code != 251:
                    msgs.append(f"abort retry for txn {txn.get('txn_id')} "
                                f"returned error_code={code}, expected 251")
                if 'has been aborted' not in detail:
                    msgs.append(f"abort retry for txn {txn.get('txn_id')} "
                                f"missing 'has been aborted' message")
    model = reference_model_reachable(initial, transactions, use_resolution=True)
    if not _in_vectors(final, model['reachable_vectors']):
        msgs.append(f'final balances {final} are inconsistent with explicit '
                    f'committed/aborted/retry-resolved history')
    return _violation('O_history', msgs, {
        'final_balances': final,
        'reachable_with_resolution': model['reachable_vectors'],
        'unknown_transactions': [
            {'txn_id': t.get('txn_id'), 'resolution': t.get('resolution')}
            for t in transactions if t.get('commit_outcome') == 'unknown'],
        'abort_retry_checks': abort_retry_checks,
    })
