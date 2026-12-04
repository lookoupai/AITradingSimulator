"""Chronological replay: votes before cutoff, training only after settlement."""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import heapq
from itertools import combinations

from services.consensus_evidence import (
    EVIDENCE_VERSION, Evidence, MIN_SAMPLES, baseline_probability, choose_vote, unique_predictions, same_market,
)


METHODS = ('majority', 'quality', 'diversified')


def utc_time(value, *, beijing=False):
    if not value:
        return None
    try:
        parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is not None:
        return parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed - timedelta(hours=8) if beijing else parsed


def run_walk_forward(
    items: list[dict], *, lottery_type: str, fields: list[dict], window_days: int,
    test_start: datetime | None = None, as_of: datetime | None = None,
    min_training_events: int | None = None, include_decisions: bool = False,
) -> dict:
    as_of = utc_time(as_of or datetime.now(timezone.utc))
    test_start = utc_time(test_start or (as_of - timedelta(days=7)))
    minimum = MIN_SAMPLES[lottery_type] if min_training_events is None else min_training_events
    window = timedelta(days=max(1, window_days))
    grouped = defaultdict(list)
    excluded = Counter()
    for item in items:
        cutoff = utc_time(item.get('cutoff_at'))
        created = utc_time((item.get('market_snapshot') or {}).get('prediction_at') or item.get('created_at'))
        settled = utc_time(item.get('settled_at'))
        if cutoff is None or created is None or settled is None:
            excluded['missing_timestamp'] += 1
            continue
        if created > cutoff:
            excluded['late_prediction'] += 1
            continue
        if cutoff >= as_of:
            excluded['future_event'] += 1
            continue
        grouped[str(item.get('event_key') or item.get('issue_no'))].append({
            **item, '_cutoff': cutoff, '_settled': settled,
        })

    events = []
    for event, rows in grouped.items():
        rows = unique_predictions(rows)
        decision = min(row['_cutoff'] for row in rows)
        ready = max(max(row['_settled'] for row in rows), decision + timedelta(microseconds=1))
        events.append({'key': event, 'decision': decision, 'ready': ready, 'rows': rows})
    events.sort(key=lambda event: (event['decision'], event['key']))
    settlement_order = sorted(range(len(events)), key=lambda index: events[index]['ready'])
    per = {field['key']: defaultdict(Evidence) for field in fields}
    similarities = {field['key']: defaultdict(lambda: [0, 0]) for field in fields}
    outcomes = {field['key']: {method: Evidence() for method in METHODS} for field in fields}
    benchmark = {field['key']: {method: Evidence() for method in METHODS} for field in fields}
    available = Counter()
    abstentions = {field['key']: {method: Counter() for method in METHODS} for field in fields}
    expiry = []
    position = 0
    active_events = 0
    decisions = []

    def learn(event, amount):
        for field in fields:
            fkey = field['key']
            votes = {}
            for row in event['rows']:
                value = (row.get('prediction') or {}).get(fkey)
                hit = (row.get('hit') or {}).get(fkey)
                if value in (None, '', 'null') or hit is None:
                    continue
                pid = int(row['predictor_id'])
                votes[pid] = value
                per[fkey][pid].add(hit, baseline_probability(row, fkey), amount=amount)
            for pair in combinations(sorted(votes), 2):
                similarities[fkey][pair][0] += amount
                similarities[fkey][pair][1] += amount * int(votes[pair[0]] == votes[pair[1]])

    for event in events:
        now = event['decision']
        while position < len(settlement_order) and events[settlement_order[position]]['ready'] < now:
            index = settlement_order[position]
            learn(events[index], 1)
            heapq.heappush(expiry, (events[index]['decision'], index))
            active_events += 1
            position += 1
        while expiry and expiry[0][0] < now - window:
            _time, index = heapq.heappop(expiry)
            learn(events[index], -1)
            active_events -= 1
        if now < test_start or event['ready'] > as_of:
            continue
        for field in fields:
            fkey = field['key']
            rows = [row for row in event['rows'] if (row.get('prediction') or {}).get(fkey) not in (None, '', 'null')]
            if not rows:
                continue
            if not same_market(rows, fkey):
                excluded['market_conflict'] += 1
                continue
            representative = max(rows, key=lambda row: str(row.get('created_at') or ''))
            actual = (representative.get('actual') or {}).get(fkey)
            if actual is None:
                excluded['missing_actual'] += 1
                continue
            votes = {int(row['predictor_id']): row['prediction'][fkey] for row in rows}
            available[fkey] += 1
            weights = {pid: per[fkey][pid].summary(lottery_type)['quality_weight'] for pid in votes}
            redundant = {pair: n >= 100 and same / n >= 0.9 for pair, (n, same) in similarities[fkey].items()}
            alternatives = ('大', '小') if fkey == 'big_small' else ('单', '双') if fkey == 'odd_even' else ('小单', '大双', '小双', '大单') if fkey == 'combo' else ('胜', '平', '负')
            probabilities = {value: baseline_probability(representative, fkey, value) for value in alternatives}
            favorite = max((v for v in alternatives if probabilities[v] is not None), key=lambda v: probabilities[v], default=None)
            for method in METHODS:
                selection = choose_vote(votes, weights=weights, similarities=redundant, method=method)
                status = 'warmup' if active_events < minimum else selection['status']
                value = selection['value']
                if status == 'candidate' and sum(v == value for v in votes.values()) < 2:
                    status = 'single_vote'
                if status == 'candidate':
                    outcomes[fkey][method].add(value == actual, probabilities.get(value))
                    if favorite is not None:
                        benchmark[fkey][method].add(favorite == actual, probabilities[favorite])
                else:
                    abstentions[fkey][method][status] += 1
                if include_decisions:
                    decisions.append({
                        'event_key': event['key'], 'field': fkey, 'method': method,
                        'decision_at': now.isoformat(), 'training_events': active_events,
                        'status': status, 'value': value if status == 'candidate' else None,
                        'voters': sorted(votes), 'scores': selection['scores'],
                    })
    return {
        'evidence_version': EVIDENCE_VERSION, 'lottery_type': lottery_type,
        'test_start': test_start.isoformat(), 'as_of': as_of.isoformat(),
        'training_window_days': window_days, 'min_training_events': minimum,
        'excluded': dict(excluded), 'replay_type': 'stored_predictions_before_cutoff',
        'fields': {
            field['key']: {
                'label': field.get('label') or field['key'], 'available_events': available[field['key']],
                'methods': {
                    method: {
                        **outcomes[field['key']][method].summary(lottery_type, comparisons=len(METHODS)),
                        'coverage': round(outcomes[field['key']][method].total / max(1, available[field['key']]), 4),
                        'abstentions': dict(abstentions[field['key']][method]),
                        'market_favorite': benchmark[field['key']][method].summary(lottery_type),
                    } for method in METHODS
                },
            } for field in fields
        },
        **({'decisions': decisions} if include_decisions else {}),
    }


def build_consensus_validation(db, *, user_id, lottery_type, window_days=7, evaluation_days=7):
    from lotteries.registry import get_lottery_definition
    from services.consensus_analysis_service import (
        _attach_jingcai_market_context, _fetch_pc28_predictions_as_items,
        _fetch_prediction_items, _select_predictor_pool,
    )
    definition = get_lottery_definition(lottery_type)
    pool = _select_predictor_pool(db, user_id=user_id, lottery_type=lottery_type)
    ids = [p['id'] for p in pool]
    fields = [{'key': key, 'label': dict(definition.target_options).get(key, key)} for key in definition.consensus_fields]
    as_of = datetime.now(timezone.utc).replace(tzinfo=None)
    total_days = window_days + evaluation_days + 1
    if lottery_type == 'pc28':
        items = _fetch_pc28_predictions_as_items(db, predictor_ids=ids, consensus_fields=definition.consensus_fields,
                                               time_window_days=total_days)
        conn = db.get_connection()
        try:
            # A bounded date query avoids SQLite's variable limit for many issues.
            draws = dict(conn.execute("SELECT issue_no, open_time FROM lottery_draws WHERE lottery_type='pc28' AND open_time>=?",
                                     ((as_of - timedelta(days=total_days + 1)).isoformat(' '),)))
        finally:
            conn.close()
        for item in items:
            opened = utc_time(draws.get(item['event_key']), beijing=True)
            item['cutoff_at'] = opened - timedelta(seconds=20) if opened else None
    else:
        items = _fetch_prediction_items(db, predictor_ids=ids, lottery_type=lottery_type, time_window_days=total_days)
        _attach_jingcai_market_context(db, items)
        for item in items:
            item['cutoff_at'] = utc_time(item.get('event_time'), beijing=True)
    return run_walk_forward(items, lottery_type=lottery_type, fields=fields, window_days=window_days,
                            test_start=as_of - timedelta(days=evaluation_days), as_of=as_of)
