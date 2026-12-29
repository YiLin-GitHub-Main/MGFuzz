#!/usr/bin/env python3
"""P7.4 Step 4a analysis primitives: shadow early stop and stepwise AUC.

The shadow early-stop recorder is passive: it only reports the first time
three consecutive 30-minute windows have zero new strict protocol-core
branches and zero new canonical 2PC states.  Anomaly windows are recorded but
never treated as saturation.  AUC is a step function truncated at
``t_end_sec <= budget_sec``; an aborted trial is not extended to the horizon.
"""
from __future__ import annotations

import json

WINDOW_SEC = 1800
ZERO_WINDOWS = 3


def stepwise_auc(events, budget_sec, aborted=False):
    """Stepwise AUC of cumulative new counts, with t_end <= budget truncation.

    Each event increments the value at its ``t_end_sec``.  If ``aborted`` is
    true, the final value is not held beyond the last included event.
    """
    budget = float(budget_sec)
    usable = sorted(
        [e for e in events if float(e.get('t_end_sec', 0)) <= budget],
        key=lambda e: (float(e.get('t_end_sec', 0)),
                       int(e.get('iter_idx', 0))))
    if not usable:
        return {'auc': 0.0, 'horizon_sec': 0.0 if aborted else budget,
                'event_count': 0, 'last_event_sec': None,
                'final_value': 0}
    horizon = float(usable[-1].get('t_end_sec', 0)) if aborted else budget
    area = 0.0
    prev_t = 0.0
    value = 0
    for event in usable:
        t = min(float(event.get('t_end_sec', 0)), horizon)
        area += value * max(0.0, t - prev_t)
        value += int(event.get('new_count', 0) or 0)
        prev_t = max(prev_t, t)
    area += value * max(0.0, horizon - prev_t)
    return {
        'auc': round(area, 6),
        'horizon_sec': round(horizon, 3),
        'event_count': len(usable),
        'last_event_sec': usable[-1].get('t_end_sec'),
        'final_value': value,
    }


def shadow_early_stop(events, budget_sec, window_sec=WINDOW_SEC,
                      required_zero_windows=ZERO_WINDOWS):
    """Return the first passive shadow-early-stop timestamp.

    A window containing an invalid/anomaly seed is recorded separately and
    cannot be a zero window; it resets the consecutive-zero counter.  Empty
    windows with no anomaly count as zero windows only when the run is still
    within its observed horizon.
    """
    budget = float(budget_sec)
    # The shadow frame is complete 30-minute windows within the budget.
    n_windows = int(budget // window_sec)
    windows = []
    zero_streak = 0
    trigger = None
    for index in range(n_windows):
        start = index * window_sec
        end = start + window_sec
        in_window = [
            e for e in events
            if start <= float(e.get('t_end_sec', 0)) < end]
        anomalies = [
            e for e in in_window
            if (not e.get('valid', True)) or e.get('anomalies')]
        new_code = sum(
            int(e.get('new_strict_protocol_core_branches', 0) or 0)
            for e in in_window if e not in anomalies)
        new_state = sum(
            int(e.get('new_canonical_2pc_states', 0) or 0)
            for e in in_window if e not in anomalies)
        anomaly_window = bool(anomalies)
        zero = (not anomaly_window) and new_code == 0 and new_state == 0
        if zero:
            zero_streak += 1
        else:
            zero_streak = 0
        row = {
            'window_index': index,
            'start_sec': start,
            'end_sec': end,
            'event_count': len(in_window),
            'new_strict_protocol_core_branches': new_code,
            'new_canonical_2pc_states': new_state,
            'anomaly_event_count': len(anomalies),
            'anomaly_window': anomaly_window,
            'zero_window': zero,
            'consecutive_zero_windows': zero_streak,
        }
        windows.append(row)
        if trigger is None and zero_streak >= required_zero_windows:
            trigger = end
    anomaly_events = [
        {
            'iter_idx': e.get('iter_idx'),
            't_end_sec': e.get('t_end_sec'),
            'valid': e.get('valid'),
            'anomalies': e.get('anomalies'),
        }
        for e in events
        if (not e.get('valid', True)) or e.get('anomalies')]
    return {
        'enabled': True,
        'window_sec': window_sec,
        'required_zero_windows': required_zero_windows,
        'triggered': trigger is not None,
        'triggered_at_sec': trigger,
        'windows': windows,
        'anomaly_event_count': len(anomaly_events),
        'anomaly_events': anomaly_events,
        'note': (
            'passive record only; the orchestrator never stops on this signal; '
            'anomaly windows are recorded and never counted as saturation'),
    }


def shadow_from_event_stream(events, budget_sec):
    shadow = shadow_early_stop(events, budget_sec)
    code_auc = stepwise_auc(
        [{'t_end_sec': e.get('t_end_sec'),
          'new_count': e.get('new_strict_protocol_core_branches', 0),
          'iter_idx': e.get('iter_idx')} for e in events],
        budget_sec, aborted=False)
    state_auc = stepwise_auc(
        [{'t_end_sec': e.get('t_end_sec'),
          'new_count': e.get('new_canonical_2pc_states', 0),
          'iter_idx': e.get('iter_idx')} for e in events],
        budget_sec, aborted=False)
    return {'shadow_early_stop': shadow, 'code_auc': code_auc,
            'state_auc': state_auc}


def read_jsonl(path):
    events = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line:
                events.append(json.loads(line))
    return events
