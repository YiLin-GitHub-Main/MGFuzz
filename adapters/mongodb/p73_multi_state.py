#!/usr/bin/env python3
"""P7.3 Step 1: de-labelled multi-participant 2PC protocol state schema.

State key: (coord_phase, coord_decision, shard0_state, shard1_state,
client_outcome).  Failpoint names and X_/F_/Y_ mode prefixes are forbidden.
"""
from __future__ import annotations

import json

COORD_PHASES = ('none', 'writing_participants', 'preparing', 'deciding',
                'recovering', 'sending_commit', 'sending_abort', 'completed',
                'unknown')
COORD_DECISIONS = ('none', 'commit', 'abort', 'unknown')
SHARD_STATES = ('none', 'in_progress', 'prepared', 'prepared_failover',
                'committed', 'aborted', 'unknown')
CLIENT_OUTCOMES = ('pending', 'committed', 'aborted', 'unknown', 'failed')
STATE_KEYS = ('coord_phase', 'coord_decision', 'shard0_state', 'shard1_state',
              'client_outcome')

FAILPOINT_TOKENS = (
    'onprimarytransactionalwrite', 'participantreturnnetworkerror',
    'hangbeforecommitingtxn', 'hangbeforeabortingtxn',
    'hangafterloggingapplyops', 'hangafterbatchupdate', 'hangbeforewriting',
    'hangbeforesending', 'hangbeforedeleting', 'hangafterdeleting',
    'hangaftersettingpreparestarttime', 'hangafterreservingprepare',
    'hangbeforereleasingtransactionoplughole', 'hangincommitsplitprepared',
    'failtransactionnoopwrite', 'failcommand', 'failpoint',
    'skipcommittxncheckprepare', 'restorelocksfail',
)
MODE_PREFIXES = ('X_', 'F_', 'Y_')


def _check_strings(obj, path='$'):
    if isinstance(obj, str):
        low = obj.lower()
        for tok in FAILPOINT_TOKENS:
            if tok in low:
                raise ValueError(f'failpoint label {tok!r} leaked at {path}: {obj!r}')
        for pref in MODE_PREFIXES:
            if obj.startswith(pref) or pref in obj:
                raise ValueError(f'mode prefix {pref!r} leaked at {path}: {obj!r}')
    elif isinstance(obj, dict):
        for k, v in obj.items():
            _check_strings(k, path + '.key')
            _check_strings(v, path + '.' + str(k))
    elif isinstance(obj, (list, tuple)):
        for i, v in enumerate(obj):
            _check_strings(v, f'{path}[{i}]')


def validate_multi_state(state):
    if set(state) != set(STATE_KEYS):
        raise ValueError('multi-participant state keys must be exactly '
                         + str(STATE_KEYS))
    if state['coord_phase'] not in COORD_PHASES:
        raise ValueError('invalid coord_phase ' + str(state['coord_phase']))
    if state['coord_decision'] not in COORD_DECISIONS:
        raise ValueError('invalid coord_decision ' + str(state['coord_decision']))
    if state['shard0_state'] not in SHARD_STATES:
        raise ValueError('invalid shard0_state ' + str(state['shard0_state']))
    if state['shard1_state'] not in SHARD_STATES:
        raise ValueError('invalid shard1_state ' + str(state['shard1_state']))
    if state['client_outcome'] not in CLIENT_OUTCOMES:
        raise ValueError('invalid client_outcome ' + str(state['client_outcome']))
    _check_strings(state)
    return state


def make_multi_state(coord_phase='none', coord_decision='none',
                     shard0_state='none', shard1_state='none',
                     client_outcome='pending'):
    return validate_multi_state({
        'coord_phase': coord_phase, 'coord_decision': coord_decision,
        'shard0_state': shard0_state, 'shard1_state': shard1_state,
        'client_outcome': client_outcome,
    })


def _y_intermediate_state(scenario_id, client_outcome='pending'):
    s0 = make_multi_state('none', 'none', 'in_progress', 'in_progress', 'pending')
    s1 = make_multi_state('preparing', 'none', 'prepared', 'prepared', 'pending')
    if scenario_id == '2PC3_participant_prepare_fail_abort':
        # shard1 never prepared: prepareTransaction returned code 251.
        s1 = make_multi_state('preparing', 'none', 'prepared', 'in_progress', 'pending')
    if scenario_id == '2PC1_coord_failover_before_decision':
        s2 = make_multi_state('recovering', 'none', 'prepared', 'prepared',
                              client_outcome)
        s3 = make_multi_state('completed', 'commit', 'committed', 'committed',
                              'committed')
        actions = ('transfer_and_prepare', 'coordinator_failover_before_decision',
                   'retry_commit_converged')
    elif scenario_id == '2PC2_coord_failover_after_commit_decision':
        s2 = make_multi_state('recovering', 'commit', 'prepared', 'prepared',
                              client_outcome)
        s3 = make_multi_state('completed', 'commit', 'committed', 'committed',
                              'committed')
        actions = ('transfer_and_prepare', 'commit_decision_durable_and_failover',
                   'retry_commit_converged')
    elif scenario_id == '2PC3_participant_prepare_fail_abort':
        s2 = make_multi_state('deciding', 'abort', 'prepared', 'in_progress',
                              client_outcome)
        s3 = make_multi_state('completed', 'abort', 'aborted', 'aborted',
                              'aborted')
        actions = ('prepare_started', 'participant_prepare_failed',
                   'coordinator_abort_completed')
    elif scenario_id == '2PC4_participant_failover_while_prepared':
        s2 = make_multi_state('preparing', 'none', 'prepared',
                              'prepared_failover', client_outcome)
        s3 = make_multi_state('completed', 'commit', 'committed', 'committed',
                              'committed')
        actions = ('transfer_and_prepare', 'participant_failover_while_prepared',
                   'commit_completed_after_prepared_recovery')
    elif scenario_id == '2PC5_asymmetric_commit_observer_window':
        s2 = make_multi_state('sending_commit', 'commit', 'committed',
                              'prepared', client_outcome)
        s3 = make_multi_state('completed', 'commit', 'committed', 'committed',
                              'committed')
        actions = ('transfer_and_prepare',
                   'commit_decision_and_shard0_commit',
                   'shard1_commit_released_and_converged')
    else:
        raise ValueError('unknown Y scenario ' + str(scenario_id))
    return [multi_transition(s0, s1, actions[0]),
            multi_transition(s1, s2, actions[1]),
            multi_transition(s2, s3, actions[2])]


def scenario_y_trajectory(scenario_id, intermediate_client_outcome='pending'):
    """Canonical Y-mode pure trajectories, pairwise distinct across 2PC1-2PC5."""
    return _y_intermediate_state(scenario_id, intermediate_client_outcome)


def scenario_x_trajectory():
    s0 = make_multi_state('none', 'none', 'in_progress', 'in_progress', 'pending')
    s1 = make_multi_state('preparing', 'none', 'prepared', 'prepared', 'pending')
    s2 = make_multi_state('completed', 'commit', 'committed', 'committed',
                          'committed')
    return [multi_transition(s0, s1, 'transfer_and_prepare'),
            multi_transition(s1, s2, 'commit_completed')]


def multi_transition(from_state, to_state, action=''):
    validate_multi_state(from_state)
    validate_multi_state(to_state)
    t = {'from': dict(from_state), 'to': dict(to_state)}
    if action:
        t['action'] = action
    _check_strings(t)
    return t


def multi_transition_key(t):
    return (json.dumps(t['from'], sort_keys=True),
            json.dumps(t['to'], sort_keys=True))


def multi_transition_set(transitions):
    return {multi_transition_key(t) for t in transitions}


# ---- P7.3 Step 3 mutant trajectories (de-labelled, state-pair keyed) ----

def scenario_m1a_trajectory(client_outcome='pending'):
    s0 = make_multi_state('none', 'none', 'in_progress', 'in_progress', 'pending')
    s1 = make_multi_state('preparing', 'none', 'prepared', 'in_progress', 'pending')
    s2 = make_multi_state('deciding', 'abort', 'prepared', 'in_progress', 'pending')
    s3 = make_multi_state('recovering', 'abort', 'prepared', 'in_progress', client_outcome)
    s4 = make_multi_state('completed', 'abort', 'aborted', 'aborted', 'aborted')
    return [multi_transition(s0, s1, 'abort_decision_started'),
            multi_transition(s1, s2, 'abort_decision_persisted'),
            multi_transition(s2, s3, 'coordinator_failover_before_sending_abort'),
            multi_transition(s3, s4, 'abort_recovery_completed')]


def scenario_m1b_trajectory(client_outcome='pending'):
    s0 = make_multi_state('none', 'none', 'in_progress', 'in_progress', 'pending')
    s1 = make_multi_state('preparing', 'none', 'prepared', 'prepared', 'pending')
    s2 = make_multi_state('recovering', 'commit', 'committed', 'committed', client_outcome)
    s3 = make_multi_state('completed', 'commit', 'committed', 'committed', 'committed')
    return [multi_transition(s0, s1, 'commit_decision_started'),
            multi_transition(s1, s2, 'coordinator_failover_before_doc_delete'),
            multi_transition(s2, s3, 'coordinator_doc_finalized')]


def scenario_m2a_trajectory(client_outcome='pending'):
    s0 = make_multi_state('none', 'none', 'in_progress', 'in_progress', 'pending')
    s1 = make_multi_state('preparing', 'none', 'prepared', 'prepared', 'pending')
    s2 = make_multi_state('recovering', 'commit', 'committed', 'prepared', client_outcome)
    s3 = make_multi_state('completed', 'commit', 'committed', 'committed', 'committed')
    return [multi_transition(s0, s1, 'commit_decision_started'),
            multi_transition(s1, s2, 'coordinator_recovery_with_blocked_participant_commit'),
            multi_transition(s2, s3, 'blocked_participant_commit_released')]


def scenario_m2b_trajectory(client_outcome='pending'):
    s0 = make_multi_state('none', 'none', 'in_progress', 'in_progress', 'pending')
    s1 = make_multi_state('preparing', 'none', 'prepared', 'prepared', 'pending')
    s2 = make_multi_state('sending_commit', 'commit', 'committed',
                          'prepared_failover', client_outcome)
    s3 = make_multi_state('completed', 'commit', 'committed', 'committed', 'committed')
    return [multi_transition(s0, s1, 'commit_decision_started'),
            multi_transition(s1, s2, 'participant_failover_in_asymmetric_commit_window'),
            multi_transition(s2, s3, 'participant_recovery_commit_completed')]


def scenario_m3a_trajectory(client_outcome='pending'):
    s0 = make_multi_state('none', 'none', 'in_progress', 'in_progress', 'pending')
    s1 = make_multi_state('preparing', 'none', 'prepared', 'prepared', 'pending')
    s2 = make_multi_state('deciding', 'commit', 'prepared', 'prepared', client_outcome)
    s3 = make_multi_state('completed', 'commit', 'committed', 'committed', 'committed')
    return [multi_transition(s0, s1, 'overlapping_2pc_prepare'),
            multi_transition(s1, s2, 'commit_decision_with_concurrent_conflict'),
            multi_transition(s2, s3, 'commit_completed_after_conflict_abort')]


def scenario_m3b_trajectory(client_outcome='pending'):
    s0 = make_multi_state('none', 'none', 'in_progress', 'in_progress', 'pending')
    s1 = make_multi_state('preparing', 'none', 'prepared', 'prepared', 'pending')
    s2 = make_multi_state('sending_commit', 'commit', 'committed', 'prepared', client_outcome)
    s3 = make_multi_state('completed', 'commit', 'committed', 'committed', 'committed')
    return [multi_transition(s0, s1, 'cross_shard_prepare'),
            multi_transition(s1, s2, 'asymmetric_commit_window_with_non_tx_interleaving'),
            multi_transition(s2, s3, 'commit_completed_after_non_tx_release')]
