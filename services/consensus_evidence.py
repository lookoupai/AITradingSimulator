"""Event-level evidence shared by consensus tables, replay and recorded forecasts."""
from __future__ import annotations

from collections import defaultdict
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
from itertools import combinations
from math import isfinite, sqrt
from statistics import NormalDist


EVIDENCE_VERSION = 2
PC28_BASELINES = {
    'big_small': {'大': 0.5, '小': 0.5},
    'odd_even': {'单': 0.5, '双': 0.5},
    'combo': {'小单': 0.269, '大双': 0.269, '小双': 0.231, '大单': 0.231},
}
MIN_SAMPLES = {'pc28': 200, 'jingcai_football': 30}


def same_market(items, field):
    if field != 'rqspf':
        return True
    handicaps = set()
    for item in items:
        snapshot = item.get('market_snapshot') or {}
        raw = (snapshot.get('rqspf') or {}).get('handicap')
        if raw is None:
            continue
        try:
            handicaps.add(int(raw))
        except (ValueError, TypeError):
            return False
    return len(handicaps) <= 1


def market_snapshot(match: dict, *, captured_at: str | None = None) -> dict:
    """Copy the market actually supplied to a predictor; never share mutable maps."""
    return {
        'version': 1,
        'source_provider': match.get('source_provider') or 'sina',
        'captured_at': captured_at or datetime.now(timezone.utc).isoformat(),
        'event_time': match.get('match_time') or match.get('event_time') or '',
        'spf_odds': deepcopy(match.get('spf_odds') or {}),
        'rqspf': deepcopy(match.get('rqspf') or {}),
    }


def baseline_probability(item: dict, field: str, value=None) -> float | None:
    value = (item.get('prediction') or {}).get(field) if value is None else value
    lottery = item.get('lottery_type') or ('pc28' if field in PC28_BASELINES else 'jingcai_football')
    if lottery == 'pc28':
        return PC28_BASELINES.get(field, {}).get(value)
    # A mutable lottery_events row is deliberately not an acceptable baseline.
    snapshot = item.get('market_snapshot') or {}
    if snapshot.get('version') != 1:
        return None
    odds = (snapshot.get('spf_odds') or {}) if field == 'spf' else ((snapshot.get('rqspf') or {}).get('odds') or {})
    try:
        prices = {v: float(odds[v]) for v in ('胜', '平', '负')}
        if any(not isfinite(price) or price <= 1 for price in prices.values()) or value not in prices:
            return None
    except (KeyError, TypeError, ValueError):
        return None
    return (1 / prices[value]) / sum(1 / price for price in prices.values())


@lru_cache(maxsize=128)
def _critical_value(comparisons: int) -> float:
    return NormalDist().inv_cdf(1 - 0.025 / max(1, comparisons))


def wilson_interval(hit: int, total: int, *, comparisons: int = 1) -> tuple[float | None, float | None]:
    if total <= 0:
        return None, None
    z = _critical_value(max(1, comparisons))
    p = hit / total
    den = 1 + z * z / total
    center = (p + z * z / (2 * total)) / den
    radius = z * sqrt(p * (1 - p) / total + z * z / (4 * total * total)) / den
    return max(0.0, center - radius), min(1.0, center + radius)


@dataclass
class Evidence:
    total: int = 0
    hit: int = 0
    baseline_total: int = 0
    baseline_hit: int = 0
    expected_hit: float = 0.0

    def add(self, hit, baseline=None, *, amount: int = 1):
        self.total += amount
        self.hit += int(bool(hit)) * amount
        if baseline is not None and isfinite(baseline) and 0 <= baseline <= 1:
            self.baseline_total += amount
            self.baseline_hit += int(bool(hit)) * amount
            self.expected_hit += baseline * amount

    def observe(self, item: dict, field: str, *, value=None, hit=None):
        hit = (item.get('hit') or {}).get(field) if hit is None else hit
        if hit is not None:
            self.add(hit, baseline_probability(item, field, value))

    def summary(self, lottery: str, *, comparisons: int = 1) -> dict:
        minimum = MIN_SAMPLES.get(lottery, 30)
        n = self.baseline_total
        baseline = self.expected_hit / n if n else None
        compared = self.baseline_hit / n if n else None
        coverage = n / self.total if self.total else 0.0
        lower, upper = wilson_interval(self.hit, self.total)
        edge_lower, edge_upper = wilson_interval(self.baseline_hit, n, comparisons=comparisons)
        enough = self.total >= minimum
        if not enough:
            status = 'insufficient_sample'
        elif baseline is None or coverage < 0.9:
            status = 'baseline_missing'
        elif n < minimum:
            status = 'insufficient_sample'
        elif edge_lower > baseline:
            status = 'positive_edge'
        elif edge_upper < baseline:
            status = 'negative_edge'
        else:
            status = 'no_edge'
        shrunk = ((self.baseline_hit + minimum * baseline) / (n + minimum)) if n else None
        pct = lambda value: round(value * 100, 2) if value is not None else None
        return {
            'total': self.total, 'hit': self.hit,
            'rate': pct(self.hit / self.total) if self.total else None,
            'ci_lower': pct(lower), 'ci_upper': pct(upper),
            'baseline_sample': n, 'baseline_hit': self.baseline_hit,
            'baseline_rate': pct(baseline), 'compared_rate': pct(compared),
            'baseline_coverage': round(coverage, 4),
            'excess_rate': pct(compared - baseline) if n else None,
            'smoothed_rate': pct(shrunk),
            'quality_weight': round(shrunk - baseline, 6) if n >= minimum and coverage >= 0.9 else 0.0,
            'is_reliable': enough, 'reliability_threshold': minimum,
            'evidence_status': status, 'edge_confirmed': status == 'positive_edge',
            'comparison_count': max(1, comparisons),
        }


def unique_predictions(items: list[dict]) -> list[dict]:
    """One vote per predictor/event, even when multiple runs contain that event."""
    latest = {}
    for item in items:
        key = (str(item.get('event_key') or item.get('issue_no') or ''), item['predictor_id'])
        previous = latest.get(key)
        order = (str(item.get('created_at') or ''), int(item.get('id') or 0))
        if previous is None or order > (str(previous.get('created_at') or ''), int(previous.get('id') or 0)):
            latest[key] = item
    return list(latest.values())


def predictor_similarity(matches: dict, fields: list[dict]) -> dict:
    output = {}
    for field in fields:
        key = field['key']
        counts = defaultdict(lambda: [0, 0])
        for items in matches.values():
            if not same_market(items, key):
                continue
            votes = {int(item['predictor_id']): (item.get('prediction') or {}).get(key) for item in items
                     if (item.get('prediction') or {}).get(key) not in (None, '', 'null')}
            for a, b in combinations(sorted(votes), 2):
                counts[(a, b)][0] += 1
                counts[(a, b)][1] += int(votes[a] == votes[b])
        output[key] = [
            {'pair': list(pair), 'total': n, 'same': same,
             'agreement_rate': round(100 * same / n, 2),
             'highly_similar': n >= 100 and same / n >= 0.9}
            for pair, (n, same) in sorted(counts.items(), key=lambda row: -row[1][1] / row[1][0])
        ]
    return output


def choose_vote(votes: dict[int, str], *, weights=None, similarities=None, method='majority') -> dict:
    scores = defaultdict(float)
    for pid, value in votes.items():
        weight = 1.0
        if method != 'majority':
            weight = max(0.25, min(2.0, 1 + 4 * (weights or {}).get(pid, 0.0)))
        if method == 'diversified':
            redundant = sum(
                1 for other in votes if other != pid
                and (similarities or {}).get(tuple(sorted((pid, other))), False)
            )
            weight /= 1 + redundant
        scores[value] += weight
    ranked = sorted(scores.items(), key=lambda row: (-row[1], row[0]))
    tied = len(ranked) > 1 and abs(ranked[0][1] - ranked[1][1]) < 1e-9
    return {
        'value': ranked[0][0] if ranked and not tied else None,
        'status': 'tied' if tied else ('candidate' if ranked else 'no_votes'),
        'scores': {v: round(w, 6) for v, w in ranked},
    }
