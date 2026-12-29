#!/usr/bin/env python3
"""P7.3 Step 0: cross-shard observer semantics and sharded 2PC oracle adapters."""
from __future__ import annotations

import json
from typing import Any

from p7_history_oracle import (oracle_o4_atomicity, oracle_o5_conservation,
                               oracle_o_ref_model, oracle_o_history,
                               reference_model_reachable, _norm_balances,
                               _violation)


def oracle_cross_shard_snapshot_observer(
        initial_balances: dict[str, Any], final_balances: dict[str, Any],
        transactions: list[dict[str, Any]],
        snapshots: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Cross-shard snapshot observer must see an atomic cross-shard view.

    Uses the same all-or-nothing whole-transaction reachability as O4 and the
    conservation rule of O5 for every observed snapshot.
    """
    o4 = oracle_o4_atomicity(initial_balances, final_balances, transactions,
                             snapshots)
    o5 = oracle_o5_conservation(initial_balances, final_balances, transactions,
                                snapshots)
    msgs = o4['violations'] + o5['violations']
    return _violation('O_sharded_snapshot', msgs, {
        'final_balances': _norm_balances(final_balances),
        'observer_semantics': 'cross_shard_snapshot_observer',
        'snapshot_count': len(snapshots or []),
        'O4': o4, 'O5': o5,
    })


def oracle_non_tx_local_observer(
        initial_balances: dict[str, Any], final_balances: dict[str, Any],
        transactions: list[dict[str, Any]],
        snapshots: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Non-transaction local observer: transient single-sided visibility is legal.

    Only the converged final state and snapshots explicitly marked as converged
    are checked against the final reference model; transient snapshots during
    the commit window are not treated as atomicity violations.
    """
    msgs = []
    initial = _norm_balances(initial_balances)
    final = _norm_balances(final_balances)
    model = reference_model_reachable(initial, transactions,
                                      use_resolution=True)
    if final not in model['reachable_vectors']:
        msgs.append(f'final balances {final} miss reference-model reachable set '
                    f'{model["reachable_vectors"]}')
    if sum(final.values()) != sum(initial.values()):
        msgs.append(f'final total {sum(final.values())} != '
                    f'{sum(initial.values())}')
    checked = 0
    for i, snap in enumerate(snapshots or []):
        phase = snap.get('phase')
        if phase in ('after_convergence', 'converged', 'final'):
            checked += 1
            sb = _norm_balances(snap.get('balances') or {})
            if sb != final:
                msgs.append(f'converged local snapshot {i} {sb} != final {final}')
    return _violation('O_non_tx_local', msgs, {
        'final_balances': final,
        'observer_semantics': 'non_tx_local_observer',
        'snapshot_count': len(snapshots or []),
        'converged_snapshots_checked': checked,
        'transient_single_sided_snapshots_allowed': True,
    })


def oracle_o1_sharded(shard0_nodes: list[dict[str, Any]],
                      shard1_nodes: list[dict[str, Any]],
                      expected: dict[str, Any]) -> dict[str, Any]:
    """O1: all three replica-set nodes on each shard agree, and the combined
    state equals the expected reference state.
    """
    msgs = []
    if len(shard0_nodes) != 3:
        msgs.append(f'shard0 node count {len(shard0_nodes)} != 3')
    if len(shard1_nodes) != 3:
        msgs.append(f'shard1 node count {len(shard1_nodes)} != 3')
    if shard0_nodes and any(n != shard0_nodes[0] for n in shard0_nodes[1:]):
        msgs.append(f'shard0 nodes disagree: {shard0_nodes}')
    if shard1_nodes and any(n != shard1_nodes[0] for n in shard1_nodes[1:]):
        msgs.append(f'shard1 nodes disagree: {shard1_nodes}')
    combined = {}
    if shard0_nodes:
        combined.update(shard0_nodes[0])
    if shard1_nodes:
        combined.update(shard1_nodes[0])
    expected_n = _norm_balances(expected)
    if combined != expected_n:
        msgs.append(f'combined shard state {combined} != expected {expected_n}')
    return _violation('O1_sharded', msgs, {
        'shard0_nodes': shard0_nodes, 'shard1_nodes': shard1_nodes,
        'combined': combined, 'expected': expected_n,
        'node_count_per_shard': [len(shard0_nodes), len(shard1_nodes)],
    })


def oracle_sharded_history(
        initial_balances: dict[str, Any], final_balances: dict[str, Any],
        transactions: list[dict[str, Any]],
        cross_shard_snapshots: list[dict[str, Any]] | None = None,
        local_snapshots: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """Combined sharded oracle with distinct observer semantics."""
    o4 = oracle_o4_atomicity(initial_balances, final_balances, transactions,
                             cross_shard_snapshots)
    o5 = oracle_o5_conservation(initial_balances, final_balances, transactions,
                                cross_shard_snapshots)
    oref = oracle_o_ref_model(initial_balances, final_balances, transactions,
                              cross_shard_snapshots)
    ohist = oracle_o_history(initial_balances, final_balances, transactions,
                             cross_shard_snapshots)
    local = oracle_non_tx_local_observer(
        initial_balances, final_balances, transactions, local_snapshots)
    msgs = []
    for name, o in (('O4', o4), ('O5', o5), ('O_ref_model', oref),
                    ('O_history', ohist), ('O_non_tx_local', local)):
        msgs.extend(f'{name}: {m}' for m in o['violations'])
    return _violation('O_sharded_history', msgs, {
        'final_balances': _norm_balances(final_balances),
        'O4': o4, 'O5': o5, 'O_ref_model': oref,
        'O_history': ohist, 'O_non_tx_local': local,
    })
