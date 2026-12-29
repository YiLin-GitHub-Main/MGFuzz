#!/usr/bin/env python3
"""P7.4 de-labelled protocol-state trajectories for parametric mutants.

The state schema is the frozen P7.3 one: (coord_phase, coord_decision,
shard0_state, shard1_state, client_outcome).  Trajectories follow the P7.3
stage conventions (initial -> prepared -> decision/failover -> converged) and
are parameterised by topology, coordinator ownership and the fault stage.
Intermediate client outcomes come from the run observations.  Action labels
are ignored by the transition key and never contain failpoint names or
X_/F_/Y_ mode prefixes.
"""
from __future__ import annotations

from p73_multi_state import make_multi_state, multi_transition, multi_transition_key


def _with_outcome(state, outcome):
    if outcome not in ('pending', 'committed', 'aborted', 'unknown', 'failed'):
        outcome = 'pending'
    return make_multi_state(
        state['coord_phase'], state['coord_decision'],
        state['shard0_state'], state['shard1_state'], outcome)


def cross_initial():
    return make_multi_state('none', 'none', 'in_progress', 'in_progress', 'pending')


def single_initial():
    return make_multi_state('none', 'none', 'none', 'in_progress', 'pending')


def prepared():
    return make_multi_state('preparing', 'none', 'prepared', 'prepared', 'pending')


def preparing_abort(coord):
    return make_multi_state(
        'preparing', 'none',
        'prepared' if coord == 'shard0' else 'in_progress',
        'prepared' if coord == 'shard1' else 'in_progress',
        'pending')


def deciding_commit():
    return make_multi_state('deciding', 'commit', 'prepared', 'prepared', 'pending')


def recovering_commit():
    return make_multi_state('recovering', 'commit', 'prepared', 'prepared', 'pending')


def recovering_commit_committed():
    return make_multi_state('recovering', 'commit', 'committed', 'committed', 'pending')


def recovering_none():
    return make_multi_state('recovering', 'none', 'prepared', 'prepared', 'pending')


def deciding_abort(coord):
    return make_multi_state(
        'deciding', 'abort',
        'prepared' if coord == 'shard0' else 'in_progress',
        'prepared' if coord == 'shard1' else 'in_progress',
        'pending')


def recovering_abort(coord):
    return make_multi_state(
        'recovering', 'abort',
        'prepared' if coord == 'shard0' else 'in_progress',
        'prepared' if coord == 'shard1' else 'in_progress',
        'pending')


def prepared_failover_participant(coord):
    return make_multi_state(
        'preparing', 'none',
        'prepared_failover' if coord == 'shard1' else 'prepared',
        'prepared_failover' if coord == 'shard0' else 'prepared',
        'pending')


def sending_commit_state(coord, participant_state):
    return make_multi_state(
        'sending_commit', 'commit',
        'committed' if coord == 'shard0' else participant_state,
        'committed' if coord == 'shard1' else participant_state,
        'pending')


def recovering_commit_block(coord):
    return make_multi_state(
        'recovering', 'commit',
        'committed' if coord == 'shard0' else 'prepared',
        'committed' if coord == 'shard1' else 'prepared',
        'pending')


def final_cross(outcome):
    if outcome == 'committed':
        return make_multi_state('completed', 'commit', 'committed', 'committed', 'committed')
    return make_multi_state('completed', 'abort', 'aborted', 'aborted', 'aborted')


def final_single(outcome):
    if outcome == 'committed':
        return make_multi_state('none', 'none', 'none', 'committed', 'committed')
    return make_multi_state('none', 'none', 'none', 'aborted', 'aborted')


def _dedupe(states):
    out = []
    for state in states:
        if not out or out[-1] != state:
            out.append(state)
    return out


def build_trajectory(spec, target_outcome=None, stage_outcomes=None):
    """Build the deterministic de-labelled state trajectory for one mutant.

    ``stage_outcomes`` maps an intermediate stage label to the observed
    client outcome (pending/failed/unknown); the final outcome is
    ``target_outcome`` (committed/aborted).
    """
    stage_outcomes = stage_outcomes or {}
    target = spec['transactions'][0]
    pattern = spec['pattern']
    coord = target.get('coordinator_shard')
    recipe = spec['fault_plan']['recipe']
    events = spec['fault_plan']['events']
    coordinator_event = next(
        (e for e in events if e.get('role') == 'coordinator'), None)
    participant_event = next(
        (e for e in events if e.get('role') == 'participant'), None)
    failpoint_name = None
    if coordinator_event:
        failpoint_name = coordinator_event['name']
    elif participant_event:
        failpoint_name = participant_event['name']
    stepdown = spec['fault_plan'].get('stepdown') or {}
    stepdown_role = stepdown.get('role')
    if target_outcome is None:
        target_outcome = spec.get('target_outcome', 'committed')

    def outcome(label, default=None):
        return stage_outcomes.get(label, default or 'pending')

    def st(label, base, default=None):
        return _with_outcome(base, outcome(label, default))

    if pattern == 'single_shard':
        states = [st('initial', single_initial(), 'pending'),
                  _with_outcome(final_single(target_outcome), target_outcome)]
        states = _dedupe(states)
        return [multi_transition(states[i], states[i + 1], f'stage_{i + 1}')
                for i in range(len(states) - 1)]

    final_state = _with_outcome(final_cross(target_outcome), target_outcome)
    if recipe in ('coord_hang_stepdown_commit', 'coord_hang_retry_commit'):
        states = [st('initial', cross_initial(), 'pending'),
                  st('prepared', prepared(), stage_outcomes.get('window', 'pending'))]
        if failpoint_name == 'hangBeforeWritingDecision' and stepdown_role == 'coordinator':
            states.append(st('recovering_none', recovering_none(),
                             stage_outcomes.get('post_stepdown', 'pending')))
        elif failpoint_name == 'hangBeforeSendingCommit' and stepdown_role == 'coordinator':
            states.append(st('recovering_commit', recovering_commit(),
                             stage_outcomes.get('post_stepdown', 'pending')))
        elif failpoint_name == 'hangBeforeSendingCommit':
            states.append(st('deciding_commit', deciding_commit(),
                             stage_outcomes.get('window', 'pending')))
        elif failpoint_name == 'hangBeforeDeletingCoordinatorDoc' and stepdown_role == 'coordinator':
            states.append(st('recovering_commit_committed', recovering_commit_committed(),
                             stage_outcomes.get('post_stepdown',
                                                stage_outcomes.get('window', 'pending'))))
        elif failpoint_name == 'hangBeforeWritingParticipantList':
            pass
        elif failpoint_name not in ('hangBeforeWritingDecision',
                                    'hangBeforeSendingCommit',
                                    'hangBeforeDeletingCoordinatorDoc'):
            raise ValueError('unsupported commit failpoint ' + str(failpoint_name))
        states.append(final_state)
    elif recipe == 'coord_commit_block_participant':
        states = [st('initial', cross_initial(), 'pending'),
                  st('prepared', prepared(), stage_outcomes.get('window', 'pending'))]
        if stepdown_role == 'coordinator':
            states.append(st('recovering_commit_block',
                             recovering_commit_block(coord),
                             stage_outcomes.get('post_stepdown',
                                                stage_outcomes.get('window', 'pending'))))
        else:
            participant_state = 'prepared_failover' if (
                stepdown_role == 'participant') else 'prepared'
            states.append(st('sending_commit',
                             sending_commit_state(coord, participant_state),
                             stage_outcomes.get('participant_block',
                                                stage_outcomes.get('post_stepdown',
                                                                   stage_outcomes.get('window', 'pending')))))
        states.append(final_state)
    elif recipe == 'coord_hang_abort':
        states = [st('initial', cross_initial(), 'pending'),
                  st('preparing_abort', preparing_abort(coord), 'pending'),
                  st('deciding_abort', deciding_abort(coord),
                     stage_outcomes.get('window', 'pending'))]
        if stepdown_role == 'coordinator':
            states.append(st('recovering_abort', recovering_abort(coord),
                             stage_outcomes.get('post_stepdown', 'pending')))
        states.append(_with_outcome(final_cross('aborted'), 'aborted'))
    elif recipe == 'participant_prepared_stepdown':
        states = [st('initial', cross_initial(), 'pending'),
                  st('prepared', prepared(), stage_outcomes.get('window', 'pending')),
                  st('prepared_failover',
                     prepared_failover_participant(coord),
                     stage_outcomes.get('post_stepdown', 'pending')),
                  final_state]
    else:
        raise ValueError('unsupported recipe ' + str(recipe))
    states = _dedupe(states)
    return [multi_transition(states[i], states[i + 1], f'stage_{i + 1}')
            for i in range(len(states) - 1)]


def transition_key_set(trajectory):
    return {multi_transition_key(t) for t in trajectory}
