#!/usr/bin/env python3
"""P7.4 Step 2b dual-caliber protocol-state helpers.

Compatibility view: the frozen 0ed3b17 five-tuple canonical state
(``canonical_protocol_state`` / ``canonical_protocol_state_roles``).

Enhanced view: a de-labelled server-owned state built only from the new
direct server fields: coordinator document presence/decision, target
participant transaction states from ``config.transactions``, target prepared
lock count, and currentOp prepared-lock waiters.  The enhanced view is
diagnostic and never participates in the Go/Hold/Stop gate.
"""
from __future__ import annotations

import json

from p73_multi_state import (multi_transition_key, validate_multi_state)
from p74_protocol_state import (build_trajectory, cross_initial, prepared,
                                final_cross, recovering_commit,
                                recovering_abort, recovering_none)
from p74_protocol_state_canonical import (canonical_transition_key_roles,
                                          canonical_transition_key_sorted)
from p74_server_state import summarize_target_states

ENHANCED_STATE_VERSION = 'server_observed_v1'
ENHANCED_STATE_FIELDS = (
    'coordinator_doc_state', 'coordinator_decision',
    'participant_state_multiset', 'prepared_lock_target_count',
    'lock_waiter_present', 'active_transaction_op_count',
    'concurrent_transaction_op_while_prepared',
)


def enhanced_state_from_summary(summary):
    return {
        'coordinator_doc_state': summary.get('coordinator_doc_state'),
        'coordinator_decision': summary.get('coordinator_decision'),
        'participant_state_multiset': list(
            summary.get('participant_state_multiset') or []),
        'prepared_lock_target_count': int(
            summary.get('prepared_lock_target_count') or 0),
        'lock_waiter_present': bool(summary.get('lock_waiter_present')),
        'active_transaction_op_count': int(
            summary.get('active_transaction_op_count') or 0),
        'concurrent_transaction_op_while_prepared': bool(
            summary.get('concurrent_transaction_op_while_prepared')),
    }


def enhanced_state_from_observation(observation):
    summary = observation.get('server_target_summary')
    if not summary:
        summary = summarize_target_states(
            observation.get('server_observation') or {})
    return enhanced_state_from_summary(summary)


def enhanced_state_key(state):
    return json.dumps(state, sort_keys=True)


def enhanced_states_from_event(event):
    states = {}
    for obs in event.get('protocol_observations') or []:
        state = enhanced_state_from_observation(obs)
        states[enhanced_state_key(state)] = obs.get('stage')
    return states


def enhanced_transitions_from_event(event):
    observations = event.get('protocol_observations') or []
    keys = [enhanced_state_key(enhanced_state_from_observation(obs))
            for obs in observations]
    # Consecutive identical server snapshots are observation granularity, not
    # protocol transitions.  Keep the diagnostic transition set clean.
    dedup = []
    for key in keys:
        if not dedup or dedup[-1] != key:
            dedup.append(key)
    return {(dedup[i], dedup[i + 1]) for i in range(len(dedup) - 1)}


def enhanced_projection(state):
    """Projection using only fields with historical five-tuple analogues."""
    return {
        'coordinator_decision': state.get('coordinator_decision'),
        'participant_state_multiset': state.get(
            'participant_state_multiset', []),
    }


def observer_reporting_function(function_name, path):
    """True for currentOp/serverStatus-only transaction-coordinator reporting.

    These functions are part of the new server-observation harness, not the
    2PC prepare/decision/recovery state machine.  They are kept separate from
    the protocol-core gate and listed explicitly in the audit.
    """
    low = (function_name or '').lower()
    if path == 'db/s/transaction_coordinator.cpp' and 'reportstate' in low:
        return True
    if (path == 'db/s/transaction_coordinator_catalog.cpp'
            and '6filter' in low):
        return True
    if (path == 'db/s/transaction_coordinator_service.cpp'
            and 'reportcoordinators' in low):
        return True
    if (path == 'db/s/transaction_coordinator_worker_curop_repository_mongod.cpp'
            and 'reportstate' in low):
        return True
    if 'reportstate' in low and 'transactioncoordinator' in low:
        return True
    if 'reportcoordinators' in low:
        return True
    if 'curop' in low and 'reportstate' in low:
        return True
    return False


def compat_trajectory(spec, event):
    """Return a compatibility trajectory (list of old five-tuple transitions).

    For recipes supported by the frozen builder we call it directly.  The new
    recipes are mapped only at protocol milestones that represent distinct
    state-machine states; stage labels and client polling artifacts are not
    added as synthetic states.
    """
    recipe = spec['fault_plan']['recipe']
    target_outcome = event.get('observed_target_outcome')
    if target_outcome not in ('committed', 'aborted'):
        target_outcome = spec.get('target_outcome')
    stage_outcomes = {}
    for obs in event.get('protocol_observations') or []:
        stage = obs.get('stage')
        if stage in ('window', 'post_stepdown', 'participant_block'):
            stage_outcomes[stage] = obs.get('client_outcome', 'pending')
    if recipe in ('coord_hang_stepdown_commit', 'coord_hang_retry_commit',
                  'coord_commit_block_participant', 'coord_hang_abort',
                  'participant_prepared_stepdown', 'single_shard_commit_block'):
        try:
            return build_trajectory(spec, target_outcome, stage_outcomes)
        except Exception:
            pass
    if recipe == 'dual_stepdown_prepared':
        return _dual_stepdown_trajectory(spec, event, target_outcome)
    if recipe == 'recovery_second_stepdown':
        return _recovery_second_trajectory(spec, event, target_outcome)
    if recipe == 'prepare_retryable_failure':
        return _prepare_retry_trajectory(spec, event, target_outcome)
    raise ValueError('unsupported Step2b compatibility recipe ' + recipe)


def _dual_stepdown_trajectory(spec, event, target_outcome):
    stage_outcomes = {}
    for obs in event.get('protocol_observations') or []:
        if obs.get('stage') in ('window', 'post_stepdown', 'final'):
            stage_outcomes[obs['stage']] = obs.get('client_outcome', 'pending')
    if target_outcome == 'committed':
        final_state = final_cross('committed')
    else:
        final_state = final_cross('aborted')
    states = [
        cross_initial(),
        # Window is the decision-durable/prepared state.
        prepared(),
    ]
    # The post_stepdown observation in the dual-stepdown run is normally
    # already completed (or completing).  Only add it if the server state is
    # still distinct from the final state; do not manufacture a recovery
    # state from a coarse stage label.
    post = _stage_observation(event, 'post_stepdown')
    if post is not None:
        summary = post.get('server_target_summary') or {}
        coord_absent = summary.get('coordinator_doc_state') == 'absent'
        committed = summary.get('participant_state_multiset') == [
            'committed', 'committed']
        if not (coord_absent and committed):
            # If both shards are committed the transaction is already at the
            # final server state; adding a second final-like state would be
            # pure observation granularity.
            pass
    states.append(final_state)
    return _dedupe_trajectory(states)


def _stage_observation(event, stage):
    for obs in event.get('protocol_observations') or []:
        if obs.get('stage') == stage:
            return obs
    return None


def _recovery_second_trajectory(spec, event, target_outcome):
    final_state = final_cross(
        'committed' if target_outcome == 'committed' else 'aborted')
    window_obs = _stage_observation(event, 'window')
    recovery_obs = _stage_observation(event, 'recovery_window')
    post_second = _stage_observation(event, 'post_second_stepdown')
    states = [cross_initial(), prepared()]
    # Recovery state after the first failover.
    if recovery_obs is not None:
        states.append(_with_outcome(
            _recovering_state_from_summary(
                spec, recovery_obs.get('server_target_summary') or {}),
            recovery_obs.get('client_outcome', 'pending')))
    # A participant failover during recovery is a distinct server state.
    second = spec['fault_plan'].get('stepdown_second') or {}
    if (second.get('role') == 'participant' and post_second is not None):
        summary = post_second.get('server_target_summary') or {}
        coord_present = summary.get('coordinator_doc_state') in (
            'present_commit', 'present_abort', 'present_no_decision')
        if coord_present:
            states.append(_with_outcome(
                _recovering_participant_failover_state(
                    spec, second, summary),
                post_second.get('client_outcome', 'pending')))
    states.append(final_state)
    return _dedupe_trajectory(states)


def _recovering_state_from_summary(spec, summary):
    coord = spec['transactions'][0]['coordinator_shard']
    decision = summary.get('coordinator_decision', 'none')
    if decision == 'commit':
        return recovering_commit()
    if decision == 'abort':
        return recovering_abort(coord)
    return recovering_none()


def _recovering_participant_failover_state(spec, second, summary):
    from p73_multi_state import make_multi_state
    coord = spec['transactions'][0]['coordinator_shard']
    decision = summary.get('coordinator_decision', 'commit')
    if decision not in ('commit', 'abort'):
        decision = 'commit'
    coord_state = 'prepared'
    participant_state = 'prepared_failover'
    if coord == 'shard0':
        s0, s1 = coord_state, participant_state
    else:
        s0, s1 = participant_state, coord_state
    return make_multi_state('recovering', decision, s0, s1, 'pending')


def _prepare_retry_trajectory(spec, event, target_outcome):
    """Conservative compatibility mapping for prepare-retry operators.

    The prepare error is a transient fault.  We retain initial, a prepare-stage
    state only when the server shows prepared/participating participants, and
    the resolved final state.  We do not add client-polling transients.
    """
    states = [cross_initial()]
    window = _stage_observation(event, 'window')
    if window is not None:
        summary = window.get('server_target_summary') or {}
        participants = summary.get('participant_state_multiset') or []
        if participants:
            from p73_multi_state import make_multi_state
            # Preserve shard identity from the raw server observation when
            # available.
            raw = window.get('server_observation') or {}
            txns = raw.get('config_transactions_target_by_role') or {}
            def _role_state(role):
                docs = txns.get(role) or []
                for doc in docs:
                    if doc.get('state'):
                        return doc['state']
                return 'none'
            s0 = _role_state('shard0')
            s1 = _role_state('shard1')
            if s0 == 'none' and s1 == 'none':
                s0 = 'prepared'
                s1 = 'prepared'
            states.append(make_multi_state(
                'preparing', 'none', s0, s1, 'pending'))
    states.append(final_cross(
        'committed' if target_outcome == 'committed' else 'aborted'))
    return _dedupe_trajectory(states)


def _with_outcome(state, outcome):
    from p73_multi_state import make_multi_state
    if outcome not in ('pending', 'committed', 'aborted', 'unknown', 'failed'):
        outcome = 'pending'
    return make_multi_state(state['coord_phase'], state['coord_decision'],
                            state['shard0_state'], state['shard1_state'],
                            outcome)


def _dedupe_trajectory(states):
    dedup = []
    for state in states:
        if not dedup or dedup[-1] != state:
            dedup.append(state)
    return [
        {'from': dedup[i], 'to': dedup[i + 1]}
        for i in range(len(dedup) - 1)
    ]


def compat_transition_key_sets(transitions, coordinator_shard):
    sorted_keys = {canonical_transition_key_sorted(t) for t in transitions}
    role_keys = {
        canonical_transition_key_roles(t, coordinator_shard)
        for t in transitions}
    return sorted_keys, role_keys
