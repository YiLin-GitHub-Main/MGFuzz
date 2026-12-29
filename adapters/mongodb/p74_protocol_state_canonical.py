#!/usr/bin/env python3
"""P7.4 Step 2 recalc: role-normalised protocol-state views.

The original P7.4 state key kept ordered ``(shard0_state, shard1_state)``.
A mutant whose coordinator is on shard1 therefore looked "new" even when its
state was the shard0/shard1 mirror of a P7.3 historical state.  This module
provides two equivalent canonical views:

1. ``canonical_protocol_state`` -- a role-agnostic view that sorts the two
   participant shard states into an ordered multiset.  It needs no historical
   coordinator-location assumption and is the primary canonical view used by
   the read-only recalculation.
2. ``canonical_protocol_state_roles`` -- an explicit
   ``(coord_state, participant_state)`` view when the coordinator shard is
   known (P7.4 manifest target coordinator shard; historical P7.3 targets all
   have the coordinator on shard0).  It is reported as a confirmation view.

Single-shard, non-2PC transactions (``coord_phase == 'none'`` and
``totalStartedTwoPhaseCommit == 0``) are not 2PC protocol states and are
bucketed separately by the recalc driver.
"""
from __future__ import annotations

import json

from p73_multi_state import validate_multi_state


def _validate(state):
    validate_multi_state(state)
    return state


def canonical_protocol_state(state):
    """Return the role-agnostic canonical form (ordered shard-state multiset)."""
    state = _validate(state)
    return {
        'coord_phase': state['coord_phase'],
        'coord_decision': state['coord_decision'],
        'participant_state_multiset': sorted(
            [state['shard0_state'], state['shard1_state']]),
        'client_outcome': state['client_outcome'],
    }


def canonical_protocol_state_roles(state, coordinator_shard):
    """Return the coordinator/participant role canonical form."""
    state = _validate(state)
    if coordinator_shard not in ('shard0', 'shard1'):
        raise ValueError('coordinator_shard must be shard0 or shard1')
    if coordinator_shard == 'shard0':
        coord_state = state['shard0_state']
        participant_state = state['shard1_state']
    else:
        coord_state = state['shard1_state']
        participant_state = state['shard0_state']
    return {
        'coord_phase': state['coord_phase'],
        'coord_decision': state['coord_decision'],
        'coord_state': coord_state,
        'participant_state': participant_state,
        'client_outcome': state['client_outcome'],
    }


def canonical_state_key(state):
    return json.dumps(canonical_protocol_state(state), sort_keys=True)


def canonical_transition_dict_sorted(transition):
    return {
        'from': canonical_protocol_state(transition['from']),
        'to': canonical_protocol_state(transition['to']),
    }


def canonical_transition_dict_roles(transition, coordinator_shard):
    return {
        'from': canonical_protocol_state_roles(
            transition['from'], coordinator_shard),
        'to': canonical_protocol_state_roles(
            transition['to'], coordinator_shard),
    }


def canonical_transition_key_sorted(transition):
    d = canonical_transition_dict_sorted(transition)
    return (json.dumps(d['from'], sort_keys=True),
            json.dumps(d['to'], sort_keys=True))


def canonical_transition_key_roles(transition, coordinator_shard):
    d = canonical_transition_dict_roles(transition, coordinator_shard)
    return (json.dumps(d['from'], sort_keys=True),
            json.dumps(d['to'], sort_keys=True))


def is_non_2pc_single_shard(target_kind, metrics_delta):
    """True when the run is a single-shard transaction with no 2PC activity."""
    started = int((metrics_delta or {}).get('totalStartedTwoPhaseCommit', 0))
    return target_kind == 'single_shard' and started == 0


def has_only_none_coord_phase(transition):
    """True when both endpoints have coord_phase 'none'."""
    return (transition['from']['coord_phase'] == 'none'
            and transition['to']['coord_phase'] == 'none')
