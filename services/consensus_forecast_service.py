"""First observed decisions, scoped by pool/configuration, never rewritten later."""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
import hashlib
import json
import re

from services.consensus_evidence import EVIDENCE_VERSION, Evidence
from services.consensus_validation import METHODS, utc_time
from utils.jingcai_football import derive_rqspf_result


def pool_key(analysis):
    config = {
        'lottery': analysis['lottery_type'], 'window': analysis.get('window_days'),
        'predictors': sorted(int(p['id']) for p in analysis.get('predictors') or []),
        'version': EVIDENCE_VERSION,
    }
    return hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()


def pc28_recording_target(db):
    from services.pc28_trusted_draw import Draw, INTERVAL, target_issue
    anchor = db.get_pc28_trusted_draw()
    target = target_issue(anchor, min_remaining=20)
    head = Draw.parse(anchor)
    if not target or head is None:
        return None
    return target, utc_time(head.opened + timedelta(seconds=INTERVAL - 20))


def record_consensus_forecasts(db, analysis, *, now=None, pc28_target=None):
    now = utc_time(now or datetime.now(timezone.utc))
    lottery = analysis['lottery_type']
    key = pool_key(analysis)
    records = []
    for rec in analysis.get('today_recommendations') or []:
        event = str(rec.get('event_key') or '')
        for field in rec.get('fields') or []:
            if lottery == 'pc28':
                if not pc28_target or str(pc28_target[0]) != event:
                    continue
                deadline = utc_time(pc28_target[1])
            else:
                deadline = utc_time(field.get('event_time'), beijing=True)
            if deadline is None or now >= deadline:
                continue
            values = {'majority': field.get('consensus_value')}
            values.update({method: (field.get('candidate_methods', {}).get(method) or {}).get('value') for method in METHODS[1:]})
            for method, value in values.items():
                # A single predictor is not a consensus, even if its vote leads.
                if int(field.get('agree_count') or 0) < 2:
                    value = None
                records.append((
                    lottery, key, event, field['field'], method, now.isoformat(' '), deadline.isoformat(' '),
                    value, (field.get('current_baselines') or {}).get(value),
                    json.dumps({'evidence_status': field.get('evidence_status'),
                                'market_handicap': field.get('market_handicap'),
                                'window_days': analysis.get('window_days'),
                                'predictor_ids': sorted(int(p['id']) for p in analysis.get('predictors') or []),
                                'evidence_version': EVIDENCE_VERSION}, ensure_ascii=False),
                ))
    if not records:
        return 0
    conn = db.get_connection()
    try:
        with conn:
            cursor = conn.executemany('''INSERT OR IGNORE INTO consensus_forecasts (
                lottery_type, pool_key, event_key, field, method, decision_at, deadline_at,
                value, baseline_probability, payload_json
            ) VALUES (?,?,?,?,?,?,?,?,?,?)''', records)
            inserted = cursor.rowcount
            conn.execute('DELETE FROM consensus_forecasts WHERE pool_key=? AND decision_at<?',
                         (key, (now - timedelta(days=90)).isoformat(' ')))
        return inserted
    finally:
        conn.close()


def recorded_performance(db, analysis, *, now=None):
    now = utc_time(now or datetime.now(timezone.utc))
    lottery = analysis['lottery_type']
    conn = db.get_connection()
    try:
        rows = conn.execute('SELECT * FROM consensus_forecasts WHERE pool_key=? ORDER BY decision_at',
                            (pool_key(analysis),)).fetchall()
        event_keys = list({row['event_key'] for row in rows})
        actuals = {}
        for start in range(0, len(event_keys), 400):
            batch = event_keys[start:start + 400]
            marks = ','.join('?' for _ in batch)
            if lottery == 'pc28':
                for row in conn.execute(f"SELECT issue_no,open_time,big_small,odd_even,combo FROM lottery_draws WHERE lottery_type='pc28' AND issue_no IN ({marks})", batch):
                    actuals[row['issue_no']] = (dict(row), utc_time(row['open_time'], beijing=True))
            else:
                for row in conn.execute(f"SELECT event_key,actual_payload,settled_at FROM prediction_items WHERE lottery_type='jingcai_football' AND status='settled' AND event_key IN ({marks}) ORDER BY settled_at", batch):
                    try:
                        actuals.setdefault(row['event_key'], (json.loads(row['actual_payload'] or '{}'), utc_time(row['settled_at'])))
                    except (ValueError, TypeError):
                        continue
    finally:
        conn.close()
    stats = defaultdict(lambda: {method: Evidence() for method in METHODS})
    recorded = defaultdict(lambda: defaultdict(int))
    settled_counts = defaultdict(lambda: defaultdict(int))
    abstained = defaultdict(lambda: defaultdict(int))
    for row in rows:
        field, method = row['field'], row['method']
        recorded[field][method] += 1
        payload, result_at = actuals.get(row['event_key'], ({}, None))
        if result_at is None or result_at > now or utc_time(row['decision_at']) >= result_at:
            continue
        value = payload.get(field)
        if lottery == 'jingcai_football' and field == 'rqspf':
            handicap = json.loads(row['payload_json']).get('market_handicap')
            score = re.fullmatch(r'\s*(\d+)\s*[:：-]\s*(\d+)\s*', payload.get('score_text') or '')
            if handicap is not None and score:
                value = derive_rqspf_result(int(score[1]), int(score[2]), handicap)
        if value is None:
            continue
        settled_counts[field][method] += 1
        if row['value'] is None:
            abstained[field][method] += 1
            continue
        stats[field][method].add(row['value'] == value, row['baseline_probability'])
    return {
        'scope': 'first_observed_on_page', 'retention_days': 90,
        'first_recorded_at': rows[0]['decision_at'] if rows else None,
        'fields': {
            field: {method: {
                **stats[field][method].summary(lottery, comparisons=len(METHODS)),
                'recorded': recorded[field][method], 'settled': settled_counts[field][method],
                'abstained': abstained[field][method],
            } for method in METHODS}
            for field in recorded
        },
    }
