"""PC28 理论分布、常规盘组合期望和贝叶斯预测。"""
from __future__ import annotations

from collections import Counter
from functools import lru_cache
from itertools import combinations_with_replacement, product

from services.pc28_split_roll import parse_draw_payload, settle_leg
from services.profit_simulator import DEFAULT_ODDS_PROFILE, PC28_PROFIT_RULES
from utils.pc28 import COMBO_VALUES, DEFAULT_PROFIT_RULE_ID, derive_pc28_attributes


_SUM_COUNTS = Counter(map(sum, product(range(10), repeat=3)))
_TOTAL = sum(_SUM_COUNTS.values())
_PRIOR_DRAWS = 200
_ATTRIBUTES = tuple(derive_pc28_attributes(n) for n in range(28))
_NUMBER_PROBS = {n: _SUM_COUNTS[n] / _TOTAL for n in range(28)}
_COMBO_COUNTS = {
    combo: sum(_SUM_COUNTS[n] for n in range(28) if _ATTRIBUTES[n]['combo'] == combo)
    for combo in COMBO_VALUES
}
_BEST_NUMBER = max(_NUMBER_PROBS, key=_NUMBER_PROBS.get)
_BEST_NUMBER_BY_COMBO = {
    combo: max((n for n in range(28) if _ATTRIBUTES[n]['combo'] == combo), key=_NUMBER_PROBS.get)
    for combo in COMBO_VALUES
}


def _build_rule_scores(rule_id: str) -> dict:
    refunds = Counter()
    returns = Counter()
    # 当前组合规则只依赖和值和三球形态，排列等价。每种无序三球代表 1、3 或 6 个有序结果。
    for triplet in combinations_with_replacement(range(10), 3):
        multiplicity = (1, 3, 6)[len(set(triplet)) - 1]
        combo = _ATTRIBUTES[sum(triplet)]['combo']
        leg = settle_leg(profit_rule_id=rule_id, metric='combo', value=combo,
                         triplet=triplet, odds_profile=DEFAULT_ODDS_PROFILE)
        returns[combo] += multiplicity * leg['return_ratio']
        if leg['result_type'] == 'refund':
            refunds[combo] += multiplicity

    return {
        combo: {
            'paid_hit_probability': (_COMBO_COUNTS[combo] - refunds[combo]) / _TOTAL,
            'refund_probability': refunds[combo] / _TOTAL,
            'loss_probability': (_TOTAL - _COMBO_COUNTS[combo]) / _TOTAL,
            'expected_net_per_unit': round(returns[combo] / _TOTAL - 1, 8),
        }
        for combo in COMBO_VALUES
    }


# 每个进程初始化一次，只保留每个规则的四组汇总；预测时按已保存的规则查表。
_RULE_SCORES = {rule: _build_rule_scores(rule) for rule in PC28_PROFIT_RULES}


def _prediction(context: dict, number: int, confidence: float | None, summary: str) -> dict:
    attrs = _ATTRIBUTES[number]
    return {
        'issue_no': context.get('next_issue_no'),
        'prediction_number': number,
        'prediction_big_small': attrs['big_small'],
        'prediction_odd_even': attrs['odd_even'],
        'prediction_combo': attrs['combo'],
        'confidence': confidence,
        'reasoning_summary': summary,
    }


def predict_theoretical_baseline(context: dict) -> tuple[dict, dict]:
    probability = _NUMBER_PROBS[_BEST_NUMBER]
    prediction = _prediction(context, _BEST_NUMBER, probability,
                             f'三球独立均匀时，13 和 14 的概率均为 {probability:.1%}，并列取较小和值。')
    return prediction, {
        'algorithm': 'pc28_theoretical_baseline_v1',
        'confidence_target': 'number',
        'number_probabilities': _NUMBER_PROBS,
        'combo_probabilities': {combo: count / _TOTAL for combo, count in _COMBO_COUNTS.items()},
        'big_small_probabilities': {'大': 0.5, '小': 0.5},
        'odd_even_probabilities': {'单': 0.5, '双': 0.5},
    }


def predict_rule_combo_ev(context: dict, predictor: dict) -> tuple[dict, dict]:
    rule_id = predictor.get('profit_rule_id') or DEFAULT_PROFIT_RULE_ID
    scores = _RULE_SCORES[rule_id]
    combo = max(COMBO_VALUES, key=lambda c: scores[c]['expected_net_per_unit'])
    best_ev = scores[combo]['expected_net_per_unit']
    prediction = _prediction(
        context, _BEST_NUMBER_BY_COMBO[combo], _COMBO_COUNTS[combo] / _TOTAL,
        f'常规盘每 1 单位的最高理论期望净收益为 {best_ev:+.5f}，按固定顺序选取{combo}。'
    )
    return prediction, {
        'algorithm': 'pc28_rule_combo_ev_v1',
        'settlement_rule': rule_id,
        'odds_profile': DEFAULT_ODDS_PROFILE,
        'stake_amount': 1,
        'confidence_target': 'combo',
        'selected_combo': combo,
        'combo_scores': scores,
    }


def _combo_bayes(context: dict, draws: list[dict]) -> tuple[dict, dict]:
    counts = Counter()
    for draw in draws:
        number = draw.get('result_number')
        if type(number) is int and 0 <= number <= 27:
            counts[_ATTRIBUTES[number]['combo']] += 1
    used = sum(counts.values())
    # 在同一整数尺度比较，确保理论概率相同的方向按 COMBO_VALUES 稳定打破平局。
    weights = {c: counts[c] * _TOTAL + _PRIOR_DRAWS * _COMBO_COUNTS[c] for c in COMBO_VALUES}
    combo = max(weights, key=weights.get)
    total = sum(weights.values())
    probabilities = {c: w / total for c, w in weights.items()}
    probability = probabilities[combo]
    summary = (f'近 {len(draws)} 期中有 {used} 期有效，平滑后{combo}概率为 {probability:.2%}。'
               if used else f'有效和值样本为 0，按理论分布选取{combo}。')
    return _prediction(context, _BEST_NUMBER_BY_COMBO[combo], probability, summary), {
        'confidence_target': 'combo',
        'usable_draws': used,
        'combo_counts': {c: counts[c] for c in COMBO_VALUES},
        'combo_probabilities': probabilities,
    }


def _convolve(left: list[int], right: list[int]) -> list[int]:
    result = [0] * (len(left) + len(right) - 1)
    for i, a in enumerate(left):
        for j, b in enumerate(right):
            result[i + j] += a * b
    return result


def _digit_bayes(context: dict, draws: list[dict]) -> tuple[dict, dict]:
    # 每球位 10 个数字各加 20 个先验计数，等价于 200 期均匀先验。
    slots = [[_PRIOR_DRAWS // 10] * 10 for _ in range(3)]
    used = 0
    for draw in draws:
        parsed = parse_draw_payload(draw.get('source_payload'))
        if parsed is None:
            continue
        digits, _ = parsed
        if sum(digits) != draw.get('result_number'):
            continue
        for slot, digit in zip(slots, digits):
            slot[digit] += 1
        used += 1

    weights = _convolve(_convolve(slots[0], slots[1]), slots[2])
    total = sum(weights)
    number = max(range(28), key=weights.__getitem__)
    probabilities = {n: w / total for n, w in enumerate(weights)}
    combos = Counter()
    for n, w in enumerate(weights):
        combos[_ATTRIBUTES[n]['combo']] += w
    summary = (f'近 {len(draws)} 期中有 {used} 期三球与和值相符，分球位平滑后和值 {number} 的概率为 {probabilities[number]:.2%}。'
               if used else f'有效三球样本为 0，使用理论分布，和值 {number} 的概率为 {probabilities[number]:.2%}。')
    return _prediction(context, number, probabilities[number], summary), {
        'confidence_target': 'number',
        'usable_draws': used,
        'number_probabilities': probabilities,
        'combo_probabilities': {c: combos[c] / total for c in COMBO_VALUES},
    }


BAYES_MODELS = {'pc28_combo_bayes_v1': _combo_bayes, 'pc28_digit_bayes_v1': _digit_bayes}


def predict_bayes(algorithm: str, context: dict, predictor: dict) -> tuple[dict, dict]:
    history = context.get('recent_draws') or []
    window = min(len(history), max(1, min(200, int(predictor.get('history_window') or 200))))
    # 自动批次共享同一份历史快照；手动预测只在本次调用内持有结果。
    cache = context.get('_pc28_bayes_batch_cache', {})
    key = (context.get('next_issue_no'), algorithm, window)
    if key not in cache:
        prediction, debug = BAYES_MODELS[algorithm](context, history[:window])
        debug.update(algorithm=algorithm, history_window=window, prior_strength=_PRIOR_DRAWS,
                     skipped_draws=window - debug['usable_draws'], prior_only=debug['usable_draws'] == 0)
        cache[key] = prediction, debug
    return cache[key]


def _recent_combo_pick(context, draws, rule=None):
    recent = 20 if rule else 5
    sums = Counter()
    scores = Counter()
    used = 0
    for index, draw in enumerate(draws):
        number = draw.get('result_number')
        if type(number) is not int or not 0 <= number <= 27:
            continue
        combo = _ATTRIBUTES[number]['combo']
        weight = 2 if index < recent else 1
        if rule:
            triplet = _verified_triplet(draw)
            if triplet is None:
                continue
            scores[combo] += weight * _unit_return(rule, triplet)
        else:
            scores[combo] += weight
        sums[number] += weight
        used += 1
    if not used:
        raise ValueError('近期返还策略缺少与和值相符的三球记录' if rule else '短窗组合策略缺少有效和值')

    total = sum(sums.values())
    if rule:
        # 其余三个方向在该期返还为零。四组均按所有有效期的同一加权本金计算净收益。
        net = {c: round(scores[c] / total - 1, 8) for c in COMBO_VALUES}
        combo = max(net, key=net.get)
        detail = {'settlement_rule': rule, 'odds_profile': DEFAULT_ODDS_PROFILE,
                  'stake_amount': 1, 'weighted_net_per_unit': net}
        summary = f'按常规盘逐期结算 {used} 期，最近 {recent} 期加倍，{combo}的加权单位净返还最高（{net[combo]:+.4f}）。'
        confidence = None
    else:
        probabilities = {c: (scores[c] + 4 * _COMBO_COUNTS[c] / _TOTAL) / (total + 4) for c in COMBO_VALUES}
        combo = max(probabilities, key=probabilities.get)
        confidence = probabilities[combo]
        detail = {'prior_strength': 4, 'combo_probabilities': probabilities, 'confidence_target': 'combo'}
        summary = f'根据 {used} 期组合频次，最近 {recent} 期加倍，平滑后{combo}居首（{confidence:.1%}）。'
    candidates = (n for n in range(28) if _ATTRIBUTES[n]['combo'] == combo)
    number = max(candidates, key=lambda n: sums[n])
    return _prediction(context, number, confidence, summary), dict(detail, usable_draws=used)


def _verified_triplet(draw):
    parsed = parse_draw_payload(draw.get('source_payload'))
    if parsed and sum(parsed[0]) == draw.get('result_number'):
        return parsed[0]
    return None


@lru_cache(maxsize=6000)
def _unit_return(rule, triplet):
    combo = _ATTRIBUTES[sum(triplet)]['combo']
    return settle_leg(profit_rule_id=rule, metric='combo', value=combo,
                      triplet=triplet, odds_profile=DEFAULT_ODDS_PROFILE)['return_ratio']


def _position_trend(context, draws):
    slots = [Counter(), Counter(), Counter()]
    used = 0
    for index, draw in enumerate(draws):
        digits = _verified_triplet(draw)
        if digits is None:
            continue
        weight = 2 if index < 5 else 1
        for counts, digit in zip(slots, digits):
            counts[digit] += weight
        used += 1
    if not used:
        raise ValueError('分球位趋势缺少与和值相符的三球记录')
    # 从新到旧插入，权重相同时 Counter 优先返回最近出现的数字。
    selected = [counts.most_common(1)[0][0] for counts in slots]
    number = sum(selected)
    summary = f'近 {used} 期有效三球，最近 5 期加倍，各位首选为 {" + ".join(map(str, selected))} = {number}。'
    return _prediction(context, number, None, summary), {'selected_digits': selected, 'usable_draws': used}


DYNAMIC_WINDOWS = {'pc28_recent_return_v2': 60, 'pc28_combo_bayes_v2': 20, 'pc28_position_trend_v2': 20}


def predict_dynamic(algorithm: str, context: dict, predictor: dict) -> tuple[dict, dict]:
    limit = DYNAMIC_WINDOWS[algorithm]
    window = min(limit, max(1, int(predictor.get('history_window') or limit)))
    draws = (context.get('recent_draws') or [])[:window]
    rule = (predictor.get('profit_rule_id') or DEFAULT_PROFIT_RULE_ID) if algorithm == 'pc28_recent_return_v2' else None
    cache = context.get('_pc28_bayes_batch_cache', {})
    key = (context.get('next_issue_no'), algorithm, len(draws), rule)
    if key not in cache:
        if algorithm == 'pc28_position_trend_v2':
            prediction, debug = _position_trend(context, draws)
        else:
            prediction, debug = _recent_combo_pick(context, draws, rule)
        debug.update(algorithm=algorithm, history_window=len(draws), skipped_draws=len(draws) - debug['usable_draws'])
        cache[key] = prediction, debug
    return cache[key]
