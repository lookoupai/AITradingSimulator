"""
多彩种收益模拟服务
"""
from __future__ import annotations

import json
from collections import defaultdict
from datetime import timedelta
from typing import Optional

from lotteries.registry import normalize_lottery_type
from services.bet_strategy import (
    BET_MODE_LABELS,
    DEFAULT_BASE_STAKE,
    DEFAULT_BET_MAX_STEPS,
    DEFAULT_BET_MODE,
    DEFAULT_BET_MULTIPLIER,
    build_bet_strategy
)
from services.pc28_roll_simulator import (
    ROLL_MODE, REPLAY_NOTE, STRUCTURES, normalize_roll_config, replay_roll, roll_period,
)
from services.pc28_play_selection import normalize_selection, selected_prediction
from utils import jingcai_football as football_utils
from utils.pc28 import (
    DEFAULT_PROFIT_RULE_ID as PC28_DEFAULT_PROFIT_RULE_ID,
    TARGET_LABELS as PC28_TARGET_LABELS,
    GROUP_PLAY_TYPES,
    derive_group_bet,
    has_abc_zero_or_nine,
    is_pc28_baozi,
    is_pc28_pair,
    is_pc28_straight,
    normalize_profit_rule as normalize_pc28_profit_rule,
    normalize_target_list as normalize_pc28_target_list,
    parse_pc28_triplet
)
from utils.timezone import (
    format_beijing_time,
    get_current_beijing_time,
    get_pc28_day_window,
    parse_beijing_time
)


PC28_SUPPORTED_SIMULATION_METRICS = ('big_small', 'odd_even', 'combo', 'number', *GROUP_PLAY_TYPES)
FOOTBALL_DEFAULT_ODDS_PROFILE = 'snapshot'
FOOTBALL_PARLAY_METRIC_MAP = {
    'spf_parlay': 'spf',
    'rqspf_parlay': 'rqspf'
}
DEFAULT_ODDS_PROFILE = 'regular'

ODDS_PROFILE_LABELS = {
    'regular': '常规盘',
    'abc': 'ABC赔率'
}

FOOTBALL_ODDS_PROFILE_LABELS = {
    FOOTBALL_DEFAULT_ODDS_PROFILE: '预测批次赔率快照'
}

COMBO_GROUPS = {
    '小单 / 大双': {'combos': {'小单', '大双'}},
    '大单 / 小双': {'combos': {'大单', '小双'}}
}

HIGH_NUMBER_ODDS = {
    0: 1000.0,
    1: 300.0,
    2: 141.0,
    3: 72.0,
    4: 55.0,
    5: 42.0,
    6: 28.0,
    7: 22.0,
    8: 18.0,
    9: 15.0,
    10: 14.0,
    11: 13.0,
    12: 12.0,
    13: 12.0,
    14: 12.0,
    15: 12.0,
    16: 13.0,
    17: 14.0,
    18: 15.0,
    19: 18.0,
    20: 22.0,
    21: 28.0,
    22: 42.0,
    23: 55.0,
    24: 72.0,
    25: 141.0,
    26: 300.0,
    27: 1000.0
}

NETDISK_NUMBER_ODDS = {
    0: 888.0,
    1: 280.0,
    2: 138.0,
    3: 58.0,
    4: 48.0,
    5: 32.0,
    6: 25.0,
    7: 20.0,
    8: 17.0,
    9: 15.0,
    10: 14.0,
    11: 13.0,
    12: 12.0,
    13: 12.0,
    14: 12.0,
    15: 12.0,
    16: 13.0,
    17: 14.0,
    18: 15.0,
    19: 17.0,
    20: 20.0,
    21: 25.0,
    22: 32.0,
    23: 48.0,
    24: 58.0,
    25: 138.0,
    26: 280.0,
    27: 888.0
}

FULLPAY_NUMBER_ODDS = {
    0: 1000.0,
    1: 320.0,
    2: 160.0,
    3: 97.0,
    4: 64.5,
    5: 46.0,
    6: 35.0,
    7: 27.2,
    8: 22.0,
    9: 18.0,
    10: 15.8,
    11: 14.4,
    12: 13.6,
    13: 13.3,
    14: 13.3,
    15: 13.6,
    16: 14.4,
    17: 15.8,
    18: 18.0,
    19: 22.0,
    20: 27.2,
    21: 35.0,
    22: 46.0,
    23: 64.5,
    24: 97.0,
    25: 160.0,
    26: 320.0,
    27: 1000.0
}


def _pc28_refund_fields(
    *,
    wraparound: bool = True,
    on_hit_sums: tuple[int, ...] = (),
    pair: bool = False,
    straight: bool = False,
    baozi: bool = False,
    abc_09: bool = False,
    odds_tiers: Optional[list] = None,
    refund_policy: str = 'none'
) -> dict:
    return {
        'refund_policy': refund_policy,
        'straight_wraparound': wraparound,
        'on_hit_refund_sum_values': list(on_hit_sums),
        'on_hit_refund_pair': pair,
        'on_hit_refund_straight': straight,
        'on_hit_refund_baozi': baozi,
        'on_hit_refund_abc_zero_or_nine': abc_09,
        'on_hit_odds_tiers': list(odds_tiers or [])
    }


def _pc28_basic(odds: float, **refund) -> dict:
    return {'kind': 'basic', 'odds': odds, **_pc28_refund_fields(**refund)}


def _pc28_combo(small_odd_big_even: float, big_odd_small_even: float, **refund) -> dict:
    return {
        'kind': 'combo_group',
        'group_odds': {
            '小单 / 大双': small_odd_big_even,
            '大单 / 小双': big_odd_small_even
        },
        **_pc28_refund_fields(**refund)
    }


def _pc28_number_map(odds_map: dict, **refund) -> dict:
    return {'kind': 'number_map', 'odds_map': odds_map, **_pc28_refund_fields(**refund)}


_NONE_REFUND = dict(refund_policy='none', wraparound=False)
_HIGH_SPECIAL_REFUND = dict(
    refund_policy='special_on_hit',
    wraparound=True,
    on_hit_sums=(13, 14),
    pair=True,
    straight=True,
    baozi=True
)
_FULLPAY_NETDISK_BS = dict(refund_policy='special_sum_on_hit', wraparound=False, on_hit_sums=(0, 27))
_FULLPAY_2_0_BS = dict(
    refund_policy='special_sum_on_hit',
    wraparound=False,
    on_hit_sums=(0, 27),
    odds_tiers=[{'sum_values': [13, 14], 'stake_gt': 2001, 'odds': 1.98}]
)
_FULLPAY_2_0_COMBO = dict(refund_policy='special_sum_on_hit', wraparound=False, on_hit_sums=(13, 14))
_FULLPAY_2_8 = dict(
    refund_policy='special_on_hit',
    wraparound=True,
    on_hit_sums=(13, 14),
    pair=True,
    straight=True,
    baozi=True
)
_FULLPAY_3_2 = dict(
    refund_policy='special_sum_or_edge_on_hit',
    wraparound=True,
    on_hit_sums=(13, 14),
    abc_09=True
)

PC28_PROFIT_RULES = {
    'pc28_netdisk': {
        'label': 'OK游戏网盘：无回本，13/14 正常赔付',
        'metrics': {
            'big_small': {
                'regular': _pc28_basic(1.998, **_NONE_REFUND),
                'abc': {'kind': 'basic', 'odds': 1.98, 'refund_policy': 'none'}
            },
            'odd_even': {
                'regular': _pc28_basic(1.998, **_NONE_REFUND),
                'abc': {'kind': 'basic', 'odds': 1.98, 'refund_policy': 'none'}
            },
            'combo': {
                'regular': _pc28_combo(3.71, 4.32, **_NONE_REFUND),
                'abc': {
                    'kind': 'combo_group',
                    'refund_policy': 'none',
                    'group_odds': {
                        '小单 / 大双': 4.8,
                        '大单 / 小双': 3.1
                    }
                }
            },
            'number': {
                'regular': _pc28_number_map(NETDISK_NUMBER_ODDS, **_NONE_REFUND),
                'abc': {'kind': 'fixed_number', 'odds': 9.8}
            }
        }
    },
    'pc28_high': {
        'label': 'OK游戏高赔常规：大小单双/组合命中且遇特殊号时退本金',
        'metrics': {
            'big_small': {
                'regular': _pc28_basic(2.846, **_HIGH_SPECIAL_REFUND),
                'abc': _pc28_basic(1.98, **_HIGH_SPECIAL_REFUND)
            },
            'odd_even': {
                'regular': _pc28_basic(2.846, **_HIGH_SPECIAL_REFUND),
                'abc': _pc28_basic(1.98, **_HIGH_SPECIAL_REFUND)
            },
            'combo': {
                'regular': _pc28_combo(6.78, 6.33, **_HIGH_SPECIAL_REFUND),
                'abc': _pc28_combo(4.9, 3.1, **_HIGH_SPECIAL_REFUND)
            },
            'number': {
                'regular': _pc28_number_map(HIGH_NUMBER_ODDS, **_NONE_REFUND),
                'abc': {'kind': 'fixed_number', 'odds': 9.9}
            }
        }
    },
    'pc28_fullpay_netdisk': {
        'label': '彩28网盘：大小单双中奖遇 0/27 退本，未中全亏；组合不退',
        'metrics': {
            'big_small': {'regular': _pc28_basic(1.99, **_FULLPAY_NETDISK_BS)},
            'odd_even': {'regular': _pc28_basic(1.99, **_FULLPAY_NETDISK_BS)},
            'combo': {'regular': _pc28_combo(3.71, 4.32, **_NONE_REFUND)},
            'number': {'regular': _pc28_number_map(FULLPAY_NUMBER_ODDS, **_NONE_REFUND)}
        }
    },
    'pc28_fullpay_2_0': {
        'label': '彩28满赔2.0：大小单双中奖遇 0/27 退本，未中全亏；组合中奖 13/14 退本；大小单双注>2001 遇 13/14 降赔 1.98',
        'metrics': {
            'big_small': {'regular': _pc28_basic(2.0, **_FULLPAY_2_0_BS)},
            'odd_even': {'regular': _pc28_basic(2.0, **_FULLPAY_2_0_BS)},
            'combo': {'regular': _pc28_combo(4.76, 4.32, **_FULLPAY_2_0_COMBO)},
            'number': {'regular': _pc28_number_map(FULLPAY_NUMBER_ODDS, **_NONE_REFUND)}
        }
    },
    'pc28_fullpay_2_8': {
        'label': '彩28满赔2.8：赔率 2.84/6.79/6.33，中奖遇 13/14+对子+顺子+豹子退本',
        'metrics': {
            'big_small': {'regular': _pc28_basic(2.84, **_FULLPAY_2_8)},
            'odd_even': {'regular': _pc28_basic(2.84, **_FULLPAY_2_8)},
            'combo': {'regular': _pc28_combo(6.79, 6.33, **_FULLPAY_2_8)},
            'number': {'regular': _pc28_number_map(FULLPAY_NUMBER_ODDS, **_NONE_REFUND)}
        }
    },
    'pc28_fullpay_3_2': {
        'label': '彩28满赔3.2：中奖遇 13/14 或 ABC 含 0/9 退本',
        'metrics': {
            'big_small': {'regular': _pc28_basic(3.2, **_FULLPAY_3_2)},
            'odd_even': {'regular': _pc28_basic(3.2, **_FULLPAY_3_2)},
            'combo': {'regular': _pc28_combo(7.0, 6.5, **_FULLPAY_3_2)},
            'number': {'regular': _pc28_number_map(FULLPAY_NUMBER_ODDS, **_NONE_REFUND)}
        }
    }
}

FOOTBALL_PROFIT_RULES = {
    football_utils.DEFAULT_PROFIT_RULE_ID: {
        'label': '竞彩足球赔率快照',
        'metrics': {
            'spf': {
                FOOTBALL_DEFAULT_ODDS_PROFILE: {'kind': 'football_single', 'metric': 'spf'}
            },
            'rqspf': {
                FOOTBALL_DEFAULT_ODDS_PROFILE: {'kind': 'football_single', 'metric': 'rqspf'}
            },
            'spf_parlay': {
                FOOTBALL_DEFAULT_ODDS_PROFILE: {'kind': 'football_parlay', 'metric': 'spf'}
            },
            'rqspf_parlay': {
                FOOTBALL_DEFAULT_ODDS_PROFILE: {'kind': 'football_parlay', 'metric': 'rqspf'}
            }
        }
    }
}

FOOTBALL_PERIOD_OPTIONS = {
    '7d': {'label': '近7天已结算比赛', 'days': 7},
    '30d': {'label': '近30天已结算比赛', 'days': 30},
    '90d': {'label': '近90天已结算比赛', 'days': 90},
    'all': {'label': '全部已结算比赛样本', 'days': None}
}

DEFAULT_FOOTBALL_PERIOD_KEY = '30d'
PC28_PERIOD_KEY = 'day'
PC28_PERIOD_LABEL = '按 PC28 盘日'


def _coerce_pc28_triplet(value) -> Optional[tuple[int, int, int]]:
    if not value:
        return None
    if isinstance(value, (list, tuple)) and len(value) == 3:
        try:
            digits = tuple(int(item) for item in value)
        except (TypeError, ValueError):
            return None
        if any(digit < 0 or digit > 9 for digit in digits):
            return None
        return digits
    return None


def build_pc28_special_flags(draw: dict, *, wraparound: bool = True) -> dict:
    source_payload = {}
    try:
        source_payload = json.loads(draw.get('source_payload') or '{}')
    except Exception:
        source_payload = {}

    triplet = _coerce_pc28_triplet(parse_pc28_triplet(source_payload.get('number')))
    result_number = int(draw.get('result_number') or 0)
    return {
        'sum_value': result_number,
        'is_special_sum': result_number in {13, 14},
        'is_pair': is_pc28_pair(triplet),
        'is_straight': is_pc28_straight(triplet, wraparound=wraparound),
        'is_baozi': is_pc28_baozi(triplet),
        'has_abc_zero_or_nine': has_abc_zero_or_nine(triplet)
    }


def _sum_refund_reason(values) -> str:
    numbers = [str(item) for item in values or []]
    if not numbers:
        return '退本金'
    return '/'.join(numbers) + ' 退本金'


def _expand_legacy_refund_profile(profile: dict) -> dict:
    if any(
        key in profile
        for key in (
            'on_hit_refund_sum_values',
            'on_hit_refund_pair',
            'on_hit_refund_straight',
            'on_hit_refund_baozi',
            'on_hit_refund_abc_zero_or_nine',
            'on_hit_odds_tiers'
        )
    ):
        return profile
    if profile.get('refund_policy') == 'special_on_hit':
        return {
            **profile,
            'on_hit_refund_sum_values': [13, 14],
            'on_hit_refund_pair': True,
            'on_hit_refund_straight': True,
            'on_hit_refund_baozi': True
        }
    return profile


def settle_pc28_metric(
    *,
    hit: bool,
    odds: float,
    stake_amount: float,
    sum_value: Optional[int],
    special_flags: dict,
    profile: dict
) -> tuple[str, Optional[str], float]:
    spec = _expand_legacy_refund_profile(profile or {})
    if not hit:
        return 'miss', None, float(odds)

    on_hit_sums = {
        int(item)
        for item in (spec.get('on_hit_refund_sum_values') or [])
        if item is not None and str(item).lstrip('-').isdigit()
    }
    if sum_value is not None and int(sum_value) in on_hit_sums:
        return 'refund', _sum_refund_reason(sorted(on_hit_sums)), float(odds)
    if special_flags.get('is_special_sum') and (13 in on_hit_sums or 14 in on_hit_sums):
        return 'refund', _sum_refund_reason(sorted(on_hit_sums)), float(odds)
    if spec.get('on_hit_refund_baozi') and special_flags.get('is_baozi'):
        return 'refund', '豹子退本金', float(odds)
    if spec.get('on_hit_refund_straight') and special_flags.get('is_straight'):
        return 'refund', '顺子退本金', float(odds)
    if spec.get('on_hit_refund_pair') and special_flags.get('is_pair'):
        return 'refund', '对子退本金', float(odds)
    if spec.get('on_hit_refund_abc_zero_or_nine') and special_flags.get('has_abc_zero_or_nine'):
        return 'refund', 'ABC 含 0/9 退本金', float(odds)

    effective_odds = float(odds)
    for tier in spec.get('on_hit_odds_tiers') or []:
        sums = {int(item) for item in (tier.get('sum_values') or []) if str(item).lstrip('-').isdigit()}
        try:
            stake_gt = float(tier.get('stake_gt') or 0)
        except (TypeError, ValueError):
            stake_gt = 0.0
        if sum_value is not None and int(sum_value) in sums and float(stake_amount) > stake_gt:
            try:
                effective_odds = float(tier.get('odds') or effective_odds)
            except (TypeError, ValueError):
                pass
            break
    return 'hit', None, effective_odds


class ProfitSimulator:
    def __init__(self, db):
        self.db = db

    def get_available_metrics(self, predictor: dict) -> list[str]:
        lottery_type = self._resolve_lottery_type(predictor)
        if lottery_type == 'jingcai_football':
            return self._get_football_available_metrics(predictor)

        targets = normalize_pc28_target_list(predictor.get('prediction_targets'))
        metrics = [metric for metric in targets if metric in PC28_SUPPORTED_SIMULATION_METRICS]
        if 'combo' in metrics:
            metrics.extend(GROUP_PLAY_TYPES)
        profit_default_metric = predictor.get('profit_default_metric')
        primary_metric = predictor.get('primary_metric')

        if profit_default_metric in metrics:
            metrics = [profit_default_metric] + [metric for metric in metrics if metric != profit_default_metric]
        elif primary_metric in metrics:
            metrics = [primary_metric] + [metric for metric in metrics if metric != primary_metric]

        return metrics

    def get_default_metric(self, predictor: dict) -> Optional[str]:
        metrics = self.get_available_metrics(predictor)
        return metrics[0] if metrics else None

    def get_metric_options(self, predictor: dict) -> list[dict]:
        lottery_type = self._resolve_lottery_type(predictor)
        return [
            {
                'key': metric,
                'label': self._metric_label(metric, lottery_type)
            }
            for metric in self.get_available_metrics(predictor)
        ]

    def get_rule_options(self, predictor_or_lottery_type=None) -> list[dict]:
        lottery_type = self._resolve_lottery_type(predictor_or_lottery_type)
        return [
            {
                'key': key,
                'label': config['label']
            }
            for key, config in self._rule_catalog(lottery_type).items()
        ]

    def get_rule_label(self, profit_rule_id: Optional[str], predictor_or_lottery_type=None) -> str:
        lottery_type = self._resolve_lottery_type(predictor_or_lottery_type)
        rules = self._rule_catalog(lottery_type)
        normalized = self._normalize_profit_rule(lottery_type, profit_rule_id)
        default_rule_id = self.get_default_rule_id(lottery_type=lottery_type)
        return rules.get(normalized, rules[default_rule_id])['label']

    def get_default_rule_id(self, predictor: dict | None = None, lottery_type: str | None = None) -> str:
        resolved_lottery_type = self._resolve_lottery_type(predictor or lottery_type)
        if resolved_lottery_type == 'jingcai_football':
            if predictor and predictor.get('profit_rule_id'):
                return football_utils.normalize_profit_rule(predictor.get('profit_rule_id'))
            return football_utils.DEFAULT_PROFIT_RULE_ID
        if predictor and predictor.get('profit_rule_id'):
            return normalize_pc28_profit_rule(predictor.get('profit_rule_id'))
        return PC28_DEFAULT_PROFIT_RULE_ID

    def get_period_options(self, predictor_or_lottery_type=None) -> list[dict]:
        lottery_type = self._resolve_lottery_type(predictor_or_lottery_type)
        if lottery_type == 'jingcai_football':
            return [
                {
                    'key': key,
                    'label': config['label']
                }
                for key, config in FOOTBALL_PERIOD_OPTIONS.items()
            ]
        return [{'key': PC28_PERIOD_KEY, 'label': PC28_PERIOD_LABEL}]

    def get_default_period_key(self, predictor_or_lottery_type=None) -> str:
        lottery_type = self._resolve_lottery_type(predictor_or_lottery_type)
        if lottery_type == 'jingcai_football':
            return DEFAULT_FOOTBALL_PERIOD_KEY
        return PC28_PERIOD_KEY

    def get_odds_profile_options(self, predictor_or_lottery_type=None) -> list[dict]:
        lottery_type = self._resolve_lottery_type(predictor_or_lottery_type)
        return [
            {
                'key': key,
                'label': label
            }
            for key, label in self._odds_profile_labels(lottery_type).items()
        ]

    def get_bet_mode_options(self, predictor=None) -> list[dict]:
        labels = dict(BET_MODE_LABELS)
        if predictor is not None and self._resolve_lottery_type(predictor) == 'pc28':
            labels[ROLL_MODE] = '过关'
        return [
            {
                'key': key,
                'label': label
            }
            for key, label in labels.items()
        ]

    def build_profit_simulation(
        self,
        predictor_id: int,
        requested_metric: Optional[str] = None,
        profit_rule_id: Optional[str] = None,
        odds_profile: str = DEFAULT_ODDS_PROFILE,
        period_key: Optional[str] = None,
        bet_mode: Optional[str] = None,
        base_stake: Optional[float] = None,
        multiplier: Optional[float] = None,
        max_steps: Optional[int] = None,
        include_records: bool = True,
        roll_config: Optional[dict] = None,
        selection_config: Optional[dict] = None,
    ) -> dict:
        predictor = self.db.get_predictor(predictor_id, include_secret=False)
        if not predictor:
            raise ValueError('预测方案不存在')

        lottery_type = self._resolve_lottery_type(predictor)
        if str(bet_mode or '').strip().lower() == ROLL_MODE:
            if lottery_type != 'pc28':
                raise ValueError('过关收益模拟仅支持 PC28')
            return self._build_pc28_roll_simulation(
                predictor, profit_rule_id, odds_profile, roll_config, include_records,
            )
        if lottery_type == 'jingcai_football':
            return self._build_football_period_simulation(
                predictor,
                requested_metric=requested_metric,
                profit_rule_id=profit_rule_id,
                odds_profile=odds_profile,
                period_key=period_key,
                bet_mode=bet_mode,
                base_stake=base_stake,
                multiplier=multiplier,
                max_steps=max_steps,
                include_records=include_records
            )

        return self._build_pc28_today_simulation(
            predictor,
            requested_metric=requested_metric,
            profit_rule_id=profit_rule_id,
            odds_profile=odds_profile,
            bet_mode=bet_mode,
            base_stake=base_stake,
            multiplier=multiplier,
            max_steps=max_steps,
            include_records=include_records,
            selection_config=selection_config,
        )

    def _build_pc28_roll_simulation(self, predictor, profit_rule_id, odds_profile, roll_config, include_records):
        config = normalize_roll_config(roll_config)
        if config['structure'] == 'single_play' and config['selection_mode'] != 'fixed' and config['play_type'] not in self.get_available_metrics(predictor):
            raise ValueError('当前方案不支持该玩法预测；可选择固定方向')
        if config['structure'] == 'follow_signal' and 'combo' not in self.get_available_metrics(predictor):
            raise ValueError('跟随预测过关需要方案支持组合预测；可选择固定结构')
        rule_id = self._resolve_rule_id(predictor, profit_rule_id)
        profile_key = self._resolve_odds_profile(odds_profile, predictor)
        start, end = roll_period(config, get_current_beijing_time())
        predictions = self.db.get_pc28_simulation_predictions(
            predictor['id'], format_beijing_time(start), format_beijing_time(end),
        )
        draws = self.db.get_draws_by_issues('pc28', [row['issue_no'] for row in predictions])

        def settle_leg(prediction, draw, metric, value, stake):
            try:
                number = int(draw['result_number'])
                if not 0 <= number <= 27 or float(draw['result_number']) != number:
                    return None
            except (KeyError, ValueError, TypeError, OverflowError):
                return None
            profile = self._get_metric_profile(rule_id, metric, profile_key, lottery_type='pc28')
            spec = _expand_legacy_refund_profile(profile)
            if any(spec.get(key) for key in ('on_hit_refund_pair', 'on_hit_refund_straight',
                                             'on_hit_refund_baozi', 'on_hit_refund_abc_zero_or_nine')):
                try:
                    payload = json.loads(draw.get('source_payload') or '{}')
                    triplet = _coerce_pc28_triplet(parse_pc28_triplet(payload.get('number')))
                except (TypeError, ValueError, AttributeError):
                    triplet = None
                if triplet is None or sum(triplet) != number:
                    return None
            odd = '单' if number % 2 else '双'
            actual = {**draw, 'big_small': '大' if number >= 14 else '小', 'odd_even': odd, 'combo': ('大' if number >= 14 else '小') + odd}
            policy = build_bet_strategy('flat', stake)
            # 模拟允许滚动超过普通基础注上限，结算使用真实金额。
            policy['base_stake'] = stake
            leg = self._build_record({**prediction, 'prediction_' + metric: value}, actual,
                                     metric, rule_id, profile_key, policy, 1)
            if leg and leg['result_type'] == 'hit':
                leg['net_profit'] = round(stake * max(0, leg['odds'] - 1), 2)
                leg['payout_amount'] = round(stake + leg['net_profit'], 2)
            return leg

        replay = replay_roll(predictions, draws, config, start=start, end=end,
                             settle_leg=settle_leg, include_records=include_records)
        structure_label = (self._metric_label(config['play_type'], 'pc28') if config['structure'] == 'single_play' else
                           '跟随组合预测' if config['structure'] == 'follow_signal' else '＋'.join(STRUCTURES[config['structure']]))
        if config['structure'] == 'single_play':
            structure_label += ' · ' + {'follow':'跟随预测','fixed':'固定买','filter':'只跟'}[config['selection_mode']] + (str(config['fixed_value']) if config['fixed_value'] is not None else '')
        roll_label = '链条滚动' if config['roll_mode'] == 'chain' else '全仓滚动'
        day_label = '北京时间自然日' if config['day_boundary'] == 'natural' else 'PC28 盘日'
        return {
            **replay, 'metric': 'roll', 'metric_label': '过关',
            'profit_rule_id': rule_id, 'profit_rule_label': self.get_rule_label(rule_id, predictor),
            'odds_profile': profile_key, 'odds_profile_label': self._odds_profile_labels('pc28')[profile_key],
            'profit_rules': self.get_rule_options(predictor), 'odds_profiles': self.get_odds_profile_options(predictor),
            'bet_modes': self.get_bet_mode_options(predictor),
            'bet_mode': ROLL_MODE, 'bet_mode_label': '过关', 'roll_config': config,
            'bet_strategy_label': f'{structure_label} · {roll_label} · {config["target_streak"]} 关',
            'bet_config': {'base_stake': config['base_amount']}, 'stake_amount': config['base_amount'],
            'stake_basis': 'per_period', 'unit_count': ({'double_group':2,'kill_group':3}.get(config['play_type'],1) if config['structure'] == 'single_play' else 2),
            'period': {'key': f'roll_{config["days"]}d', 'label': f'近 {config["days"]} 日 · {day_label}',
                       'start_time': format_beijing_time(start), 'end_time': format_beijing_time(end)},
            'odds_source_label': self._odds_profile_labels('pc28')[profile_key],
            'odds_source_description': '按所选规则与每期实际注额结算，不回看历史盘口变化。',
            'replay_note': REPLAY_NOTE + (' 定时回放按保存/抓取时间和所设延迟估算可下单时刻，套用时段、新鲜度、开奖前余量及次数限制；不包含跟单端真实轮询、网络、封盘回执和条件触发历史。' if config.get('schedule') else ''),
        }

    def build_today_simulation(
        self,
        predictor_id: int,
        requested_metric: Optional[str] = None,
        profit_rule_id: Optional[str] = None,
        odds_profile: str = DEFAULT_ODDS_PROFILE,
        period_key: Optional[str] = None,
        bet_mode: Optional[str] = None,
        base_stake: Optional[float] = None,
        multiplier: Optional[float] = None,
        max_steps: Optional[int] = None,
        include_records: bool = True
    ) -> dict:
        return self.build_profit_simulation(
            predictor_id,
            requested_metric=requested_metric,
            profit_rule_id=profit_rule_id,
            odds_profile=odds_profile,
            period_key=period_key,
            bet_mode=bet_mode,
            base_stake=base_stake,
            multiplier=multiplier,
            max_steps=max_steps,
            include_records=include_records
        )

    def _build_pc28_today_simulation(
        self,
        predictor: dict,
        requested_metric: Optional[str],
        profit_rule_id: Optional[str],
        odds_profile: str,
        bet_mode: Optional[str],
        base_stake: Optional[float],
        multiplier: Optional[float],
        max_steps: Optional[int],
        include_records: bool,
        selection_config: Optional[dict] = None,
    ) -> dict:
        available_metrics = self.get_available_metrics(predictor)
        if not available_metrics:
            raise ValueError('当前方案没有可用于收益模拟的玩法')

        effective_metric = self._resolve_metric(predictor, requested_metric, available_metrics)
        if selection_config and selection_config.get('selection_mode', 'follow') != 'fixed' and requested_metric and requested_metric not in available_metrics:
            raise ValueError('当前方案不支持该玩法预测；可选择固定方向')
        if selection_config and selection_config.get('selection_mode') == 'fixed':
            effective_metric = requested_metric or effective_metric
        selection = normalize_selection(effective_metric, selection_config)
        effective_rule_id = self._resolve_rule_id(predictor, profit_rule_id)
        normalized_odds_profile = self._resolve_odds_profile(odds_profile, predictor)
        bet_strategy = self._build_bet_strategy(
            bet_mode=bet_mode,
            base_stake=base_stake,
            multiplier=multiplier,
            max_steps=max_steps
        )
        period = get_pc28_day_window(get_current_beijing_time())

        predictions = self.db.get_recent_predictions(predictor['id'], limit=None)
        settled_predictions = [item for item in predictions if item.get('status') == 'settled']
        draws_by_issue = self.db.get_draws_by_issues('pc28', [item['issue_no'] for item in settled_predictions])

        records: list[dict] = []
        cumulative_profit = 0.0
        hit_count = 0
        refund_count = 0
        miss_count = 0
        skipped_count = 0
        total_stake = 0.0
        total_payout = 0.0
        current_bet_step = 1

        for prediction in sorted(settled_predictions, key=lambda item: int(item['issue_no'])):
            draw = draws_by_issue.get(prediction['issue_no'])
            if not draw:
                skipped_count += 1
                continue

            open_time = parse_beijing_time(draw.get('open_time'))
            if not open_time:
                skipped_count += 1
                continue

            if not (period['start'] <= open_time < period['end_exclusive']):
                continue

            chosen = selected_prediction(prediction, effective_metric, selection)
            if not chosen:
                skipped_count += 1
                continue
            record = self._build_record(
                chosen,
                draw,
                effective_metric,
                effective_rule_id,
                normalized_odds_profile,
                bet_strategy,
                current_bet_step
            )
            if not record:
                skipped_count += 1
                continue

            total_stake += record['stake_amount']
            total_payout += record['payout_amount']
            cumulative_profit += record['net_profit']
            record['cumulative_profit'] = round(cumulative_profit, 2)
            record['bet_step'] = current_bet_step
            record['bet_step_label'] = self._bet_step_label(bet_strategy, current_bet_step)
            current_bet_step = self._resolve_next_bet_step(
                bet_strategy,
                current_bet_step,
                record['result_type']
            )

            stats_result = ('hit' if record['prediction_hit'] else 'miss') if isinstance(record.get('prediction_hit'), bool) else record['result_type']
            if stats_result == 'hit':
                hit_count += 1
            elif stats_result == 'refund':
                refund_count += 1
            else:
                miss_count += 1

            if include_records:
                records.append(record)

        bet_count = hit_count + refund_count + miss_count
        total_stake = round(total_stake, 2)
        total_payout = round(total_payout, 2)
        net_profit = round(total_payout - total_stake, 2)
        roi_percentage = round(net_profit / total_stake * 100, 2) if total_stake else 0.0
        average_profit = round(net_profit / bet_count, 2) if bet_count else 0.0

        return {
            'metric': effective_metric,
            'metric_label': self._metric_label(effective_metric, 'pc28'),
            'profit_rule_id': effective_rule_id,
            'profit_rule_label': self.get_rule_label(effective_rule_id, predictor),
            'odds_profile': normalized_odds_profile,
            'odds_profile_label': self._odds_profile_labels('pc28')[normalized_odds_profile],
            'profit_rules': self.get_rule_options(predictor),
            'odds_profiles': self.get_odds_profile_options(predictor),
            'bet_modes': self.get_bet_mode_options(),
            'bet_mode': bet_strategy['mode'],
            'selection_config': selection,
            'bet_mode_label': bet_strategy['mode_label'],
            'bet_strategy_label': ('每组合 ' if effective_metric in GROUP_PLAY_TYPES else '') + self._bet_strategy_label(bet_strategy),
            'bet_config': {
                'base_stake': bet_strategy['base_stake'],
                'multiplier': bet_strategy['multiplier'],
                'max_steps': bet_strategy['max_steps'],
                'refund_action': bet_strategy['refund_action'],
                'refund_action_label': bet_strategy['refund_action_label'],
                'cap_action': bet_strategy['cap_action'],
                'cap_action_label': bet_strategy['cap_action_label']
            },
            'stake_amount': bet_strategy['base_stake'],
            'stake_basis': 'per_combo' if effective_metric in GROUP_PLAY_TYPES else 'per_bet',
            'unit_count': 2 if effective_metric == 'double_group' else 3 if effective_metric == 'kill_group' else 1,
            'available_metrics': self.get_metric_options(predictor),
            'default_metric': self.get_default_metric(predictor),
            'default_profit_rule_id': self.get_default_rule_id(predictor),
            'period_key': PC28_PERIOD_KEY,
            'period_options': self.get_period_options(predictor),
            'period': {
                'mode': 'pc28_day',
                'key': PC28_PERIOD_KEY,
                'label': PC28_PERIOD_LABEL,
                'start_time': format_beijing_time(period['start']),
                'end_time': format_beijing_time(period['end_exclusive']),
                'timezone': 'Asia/Shanghai',
                'is_dst': period['is_dst'],
                'boundary_hour': period['boundary_hour']
            },
            'odds_source_label': self._odds_profile_labels('pc28')[normalized_odds_profile],
            'odds_source_description': '按当前所选赔率盘和收益规则计算，不回看历史盘口变化。',
            'summary': {
                'bet_count': bet_count,
                'hit_count': hit_count,
                'refund_count': refund_count,
                'miss_count': miss_count,
                'skipped_count': skipped_count,
                'total_stake': total_stake,
                'total_payout': total_payout,
                'net_profit': net_profit,
                'roi_percentage': roi_percentage,
                'average_profit': average_profit
            },
            'records': records
        }

    def _build_football_period_simulation(
        self,
        predictor: dict,
        requested_metric: Optional[str],
        profit_rule_id: Optional[str],
        odds_profile: str,
        period_key: Optional[str],
        bet_mode: Optional[str],
        base_stake: Optional[float],
        multiplier: Optional[float],
        max_steps: Optional[int],
        include_records: bool
    ) -> dict:
        available_metrics = self.get_available_metrics(predictor)
        if not available_metrics:
            raise ValueError('当前方案没有可用于收益模拟的玩法')

        effective_metric = self._resolve_metric(predictor, requested_metric, available_metrics)
        effective_rule_id = self._resolve_rule_id(predictor, profit_rule_id)
        normalized_odds_profile = self._resolve_odds_profile(odds_profile, predictor)
        bet_strategy = self._build_bet_strategy(
            bet_mode=bet_mode,
            base_stake=base_stake,
            multiplier=multiplier,
            max_steps=max_steps
        )
        period_config = self._resolve_football_period(period_key)

        items = self.db.get_recent_prediction_items(
            predictor['id'],
            lottery_type='jingcai_football',
            limit=2000
        )
        settled_items = [item for item in items if item.get('status') == 'settled']
        event_map = self.db.get_lottery_event_map(
            'jingcai_football',
            [item.get('event_key') for item in settled_items if item.get('event_key')]
        )

        records: list[dict] = []
        cumulative_profit = 0.0
        hit_count = 0
        refund_count = 0
        miss_count = 0
        skipped_count = 0
        total_stake = 0.0
        total_payout = 0.0
        current_bet_step = 1
        processed_open_times: list[str] = []

        if effective_metric in FOOTBALL_PARLAY_METRIC_MAP:
            grouped_items: dict[int, list[dict]] = defaultdict(list)
            for item in settled_items:
                if item.get('run_id') is None:
                    continue
                grouped_items[int(item['run_id'])].append(item)

            ordered_groups = sorted(
                grouped_items.values(),
                key=lambda group: (
                    self._football_group_time(group, event_map) or '',
                    group[0].get('run_key') or ''
                )
            )

            for group in ordered_groups:
                record = self._build_football_parlay_record(
                    group,
                    event_map,
                    effective_metric,
                    effective_rule_id,
                    normalized_odds_profile,
                    bet_strategy,
                    current_bet_step
                )
                if not record:
                    skipped_count += 1
                    continue
                open_time = parse_beijing_time(record.get('open_time'))
                if not open_time:
                    skipped_count += 1
                    continue
                if not self._is_football_time_in_period(open_time, period_config):
                    continue

                total_stake += record['stake_amount']
                total_payout += record['payout_amount']
                cumulative_profit += record['net_profit']
                processed_open_times.append(record.get('open_time') or '--')
                record['cumulative_profit'] = round(cumulative_profit, 2)
                record['bet_step'] = current_bet_step
                record['bet_step_label'] = self._bet_step_label(bet_strategy, current_bet_step)
                current_bet_step = self._resolve_next_bet_step(
                    bet_strategy,
                    current_bet_step,
                    record['result_type']
                )

                if record['result_type'] == 'hit':
                    hit_count += 1
                else:
                    miss_count += 1

                if include_records:
                    records.append(record)
        else:
            ordered_items = sorted(
                settled_items,
                key=lambda item: (
                    (event_map.get(item.get('event_key')) or {}).get('event_time') or '',
                    item.get('issue_no') or '',
                    item.get('id') or 0
                )
            )

            for item in ordered_items:
                record = self._build_football_single_record(
                    item,
                    event_map.get(item.get('event_key')) or {},
                    effective_metric,
                    effective_rule_id,
                    normalized_odds_profile,
                    bet_strategy,
                    current_bet_step
                )
                if not record:
                    skipped_count += 1
                    continue
                open_time = parse_beijing_time(record.get('open_time'))
                if not open_time:
                    skipped_count += 1
                    continue
                if not self._is_football_time_in_period(open_time, period_config):
                    continue

                total_stake += record['stake_amount']
                total_payout += record['payout_amount']
                cumulative_profit += record['net_profit']
                processed_open_times.append(record.get('open_time') or '--')
                record['cumulative_profit'] = round(cumulative_profit, 2)
                record['bet_step'] = current_bet_step
                record['bet_step_label'] = self._bet_step_label(bet_strategy, current_bet_step)
                current_bet_step = self._resolve_next_bet_step(
                    bet_strategy,
                    current_bet_step,
                    record['result_type']
                )

                if record['result_type'] == 'hit':
                    hit_count += 1
                else:
                    miss_count += 1

                if include_records:
                    records.append(record)

        bet_count = hit_count + refund_count + miss_count
        total_stake = round(total_stake, 2)
        total_payout = round(total_payout, 2)
        net_profit = round(total_payout - total_stake, 2)
        roi_percentage = round(net_profit / total_stake * 100, 2) if total_stake else 0.0
        average_profit = round(net_profit / bet_count, 2) if bet_count else 0.0
        period = self._build_football_period(period_config, processed_open_times)

        return {
            'metric': effective_metric,
            'metric_label': self._metric_label(effective_metric, 'jingcai_football'),
            'profit_rule_id': effective_rule_id,
            'profit_rule_label': self.get_rule_label(effective_rule_id, predictor),
            'odds_profile': normalized_odds_profile,
            'odds_profile_label': self._odds_profile_labels('jingcai_football')[normalized_odds_profile],
            'profit_rules': self.get_rule_options(predictor),
            'odds_profiles': self.get_odds_profile_options(predictor),
            'bet_modes': self.get_bet_mode_options(),
            'bet_mode': bet_strategy['mode'],
            'bet_mode_label': bet_strategy['mode_label'],
            'bet_strategy_label': self._bet_strategy_label(bet_strategy),
            'bet_config': {
                'base_stake': bet_strategy['base_stake'],
                'multiplier': bet_strategy['multiplier'],
                'max_steps': bet_strategy['max_steps'],
                'refund_action': bet_strategy['refund_action'],
                'refund_action_label': bet_strategy['refund_action_label'],
                'cap_action': bet_strategy['cap_action'],
                'cap_action_label': bet_strategy['cap_action_label']
            },
            'stake_amount': bet_strategy['base_stake'],
            'available_metrics': self.get_metric_options(predictor),
            'default_metric': self.get_default_metric(predictor),
            'default_profit_rule_id': self.get_default_rule_id(predictor),
            'period_key': period['key'],
            'period_options': self.get_period_options(predictor),
            'period': period,
            'odds_source_label': self._odds_profile_labels('jingcai_football')[normalized_odds_profile],
            'odds_source_description': '使用生成该批预测时已落库的赔率快照，不回溯临场或封盘前盘口变化。',
            'summary': {
                'bet_count': bet_count,
                'hit_count': hit_count,
                'refund_count': refund_count,
                'miss_count': miss_count,
                'skipped_count': skipped_count,
                'total_stake': total_stake,
                'total_payout': total_payout,
                'net_profit': net_profit,
                'roi_percentage': roi_percentage,
                'average_profit': average_profit
            },
            'records': records
        }

    def _resolve_lottery_type(self, predictor_or_lottery_type=None) -> str:
        if isinstance(predictor_or_lottery_type, dict):
            return normalize_lottery_type(predictor_or_lottery_type.get('lottery_type'))
        return normalize_lottery_type(predictor_or_lottery_type or 'pc28')

    def _metric_label(self, metric: str, lottery_type: str) -> str:
        if lottery_type == 'jingcai_football':
            mapping = {
                'spf': '胜平负单关',
                'rqspf': '让球胜平负单关',
                'spf_parlay': '胜平负二串一',
                'rqspf_parlay': '让球胜平负二串一'
            }
            return mapping.get(metric, football_utils.TARGET_LABELS.get(metric, metric))
        return PC28_TARGET_LABELS.get(metric, metric)

    def _get_football_available_metrics(self, predictor: dict) -> list[str]:
        targets = football_utils.normalize_target_list(predictor.get('prediction_targets'))
        primary_metric = football_utils.normalize_primary_metric(
            predictor.get('profit_default_metric') or predictor.get('primary_metric')
        )
        ordered_targets = [primary_metric] + [item for item in targets if item != primary_metric] if primary_metric in targets else list(targets)

        metrics: list[str] = []
        for target in ordered_targets:
            metrics.append(target)
            metrics.append(f'{target}_parlay')
        return metrics

    def _rule_catalog(self, lottery_type: str) -> dict:
        if lottery_type == 'jingcai_football':
            return FOOTBALL_PROFIT_RULES
        return PC28_PROFIT_RULES

    def _odds_profile_labels(self, lottery_type: str) -> dict[str, str]:
        if lottery_type == 'jingcai_football':
            return FOOTBALL_ODDS_PROFILE_LABELS
        return ODDS_PROFILE_LABELS

    def _normalize_profit_rule(self, lottery_type: str, value: Optional[str]) -> str:
        if lottery_type == 'jingcai_football':
            return football_utils.normalize_profit_rule(value)
        return normalize_pc28_profit_rule(value)

    def _resolve_metric(self, predictor: dict, requested_metric: Optional[str], available_metrics: list[str]) -> str:
        metric = str(requested_metric or '').strip().lower()
        if metric in available_metrics:
            return metric
        return self.get_default_metric(predictor) or available_metrics[0]

    def _resolve_rule_id(self, predictor: dict, requested_rule_id: Optional[str]) -> str:
        lottery_type = self._resolve_lottery_type(predictor)
        if requested_rule_id:
            return self._normalize_profit_rule(lottery_type, requested_rule_id)
        return self.get_default_rule_id(predictor)

    def _resolve_odds_profile(self, odds_profile: Optional[str], predictor_or_lottery_type=None) -> str:
        lottery_type = self._resolve_lottery_type(predictor_or_lottery_type)
        labels = self._odds_profile_labels(lottery_type)
        text = str(odds_profile or '').strip().lower()
        if text in labels:
            return text
        return FOOTBALL_DEFAULT_ODDS_PROFILE if lottery_type == 'jingcai_football' else DEFAULT_ODDS_PROFILE

    def _build_bet_strategy(
        self,
        bet_mode: Optional[str],
        base_stake: Optional[float],
        multiplier: Optional[float],
        max_steps: Optional[int]
    ) -> dict:
        return build_bet_strategy(
            bet_mode=bet_mode,
            base_stake=base_stake,
            multiplier=multiplier,
            max_steps=max_steps
        )

    def _bet_strategy_label(self, bet_strategy: dict) -> str:
        if bet_strategy['mode'] == 'flat':
            return f"均注 {bet_strategy['base_stake']:.2f}U"
        return (
            f"倍投 {bet_strategy['base_stake']:.2f}U × {bet_strategy['multiplier']:.2f}"
            f" · {bet_strategy['max_steps']} 手封顶"
        )

    def _bet_step_label(self, bet_strategy: dict, bet_step: int) -> str:
        if bet_strategy['mode'] == 'flat':
            return '均注'
        return f'第 {bet_step} 手'

    def _resolve_stake_amount(self, bet_strategy: dict, bet_step: int) -> float:
        if bet_strategy['mode'] == 'flat':
            return round(bet_strategy['base_stake'], 2)
        return round(bet_strategy['base_stake'] * (bet_strategy['multiplier'] ** (bet_step - 1)), 2)

    def _resolve_next_bet_step(self, bet_strategy: dict, current_bet_step: int, result_type: str) -> int:
        if bet_strategy['mode'] == 'flat':
            return 1
        if result_type == 'hit':
            return 1
        if result_type == 'refund':
            return current_bet_step
        if current_bet_step >= bet_strategy['max_steps']:
            return 1
        return current_bet_step + 1

    def _build_record(
        self,
        prediction: dict,
        draw: dict,
        metric: str,
        profit_rule_id: str,
        odds_profile: str,
        bet_strategy: dict,
        bet_step: int
    ) -> Optional[dict]:
        if metric in GROUP_PLAY_TYPES:
            return self._build_group_record(prediction, draw, metric, profit_rule_id, odds_profile, bet_strategy, bet_step)
        profile = self._get_metric_profile(profit_rule_id, metric, odds_profile, lottery_type='pc28')
        if not profile:
            return None

        special_flags = self._build_special_flags(
            draw,
            wraparound=bool(profile.get('straight_wraparound', True))
        )
        open_time = parse_beijing_time(draw.get('open_time'))
        if not open_time:
            return None

        predicted_value = None
        actual_value = None
        ticket_label = '--'
        result_type = 'miss'
        refund_reason = None
        odds = 0.0
        stake_amount = self._resolve_stake_amount(bet_strategy, bet_step)
        sum_value = draw.get('result_number')
        parsed_sum = int(sum_value) if sum_value is not None and str(sum_value).lstrip('-').isdigit() else None

        if metric == 'big_small':
            predicted_value = prediction.get('prediction_big_small')
            actual_value = draw.get('big_small')
            if not predicted_value or not actual_value:
                return None
            odds = float(profile['odds'])
            ticket_label = predicted_value
            result_type, refund_reason, odds = settle_pc28_metric(
                hit=predicted_value == actual_value,
                odds=odds,
                stake_amount=stake_amount,
                sum_value=parsed_sum,
                special_flags=special_flags,
                profile=profile
            )
        elif metric == 'odd_even':
            predicted_value = prediction.get('prediction_odd_even')
            actual_value = draw.get('odd_even')
            if not predicted_value or not actual_value:
                return None
            odds = float(profile['odds'])
            ticket_label = predicted_value
            result_type, refund_reason, odds = settle_pc28_metric(
                hit=predicted_value == actual_value,
                odds=odds,
                stake_amount=stake_amount,
                sum_value=parsed_sum,
                special_flags=special_flags,
                profile=profile
            )
        elif metric == 'combo':
            predicted_value = prediction.get('prediction_combo')
            actual_value = draw.get('combo')
            if not predicted_value or not actual_value:
                return None
            odds = self._combo_odds_for_value(predicted_value, profile.get('group_odds') or {})
            if odds is None:
                return None
            ticket_label = predicted_value
            result_type, refund_reason, odds = settle_pc28_metric(
                hit=predicted_value == actual_value,
                odds=float(odds),
                stake_amount=stake_amount,
                sum_value=parsed_sum,
                special_flags=special_flags,
                profile=profile
            )
        elif metric == 'number':
            predicted_value = prediction.get('prediction_number')
            actual_value = draw.get('result_number')
            if predicted_value is None or actual_value is None:
                return None
            odds = self._resolve_number_odds(profile, int(predicted_value))
            if odds <= 0:
                return None
            ticket_label = str(predicted_value).zfill(2)
            result_type = 'hit' if int(predicted_value) == int(actual_value) else 'miss'
        else:
            return None

        payout_amount = self._resolve_payout_amount(result_type, odds, stake_amount)
        net_profit = round(payout_amount - stake_amount, 2)

        return {
            'issue_no': prediction['issue_no'],
            'open_time': format_beijing_time(open_time),
            'metric': metric,
            'metric_label': self._metric_label(metric, 'pc28'),
            'profit_rule_id': profit_rule_id,
            'profit_rule_label': self.get_rule_label(profit_rule_id, 'pc28'),
            'ticket_label': ticket_label,
            'predicted_value': self._display_value(metric, predicted_value),
            'actual_value': self._display_value(metric, actual_value),
            'actual_result_number': str(draw.get('result_number_text') or draw.get('result_number') or '--'),
            'result_type': result_type,
            'result_label': self._result_label(result_type),
            'refund_reason': refund_reason,
            'bet_step': bet_step,
            'bet_step_label': self._bet_step_label(bet_strategy, bet_step),
            'odds': odds,
            'stake_amount': round(stake_amount, 2),
            'payout_amount': round(payout_amount, 2),
            'net_profit': net_profit
        }

    def _build_group_record(
        self, prediction: dict, draw: dict, metric: str, profit_rule_id: str,
        odds_profile: str, bet_strategy: dict, bet_step: int,
    ) -> Optional[dict]:
        group = prediction.get('_simulation_group') or derive_group_bet(metric, prediction.get('prediction_combo'))
        if not group:
            return None
        legs = [self._build_record(
            {**prediction, 'prediction_combo': combo}, draw, 'combo', profit_rule_id,
            odds_profile, bet_strategy, bet_step,
        ) for combo in group['selected_combos']]
        if any(leg is None for leg in legs):
            return None
        # 执行账本先把每笔中奖净收益舍入到分，再加回本金。
        # 直接舍入含本返还会在 0.15 × 3.1 等金额上相差一分。
        for leg in legs:
            if leg['result_type'] == 'hit':
                leg['net_profit'] = round(leg['stake_amount'] * max(0.0, float(leg['odds']) - 1.0), 2)
                leg['payout_amount'] = round(leg['stake_amount'] + leg['net_profit'], 2)
        stake = round(sum(leg['stake_amount'] for leg in legs), 2)
        payout = round(sum(leg['payout_amount'] for leg in legs), 2)
        net = round(payout - stake, 2)
        result_type = 'hit' if net > 0 else 'miss' if net < 0 else 'refund'
        actual = draw.get('combo')
        refunds = list(dict.fromkeys(leg['refund_reason'] for leg in legs if leg.get('refund_reason')))
        ticket = '＋'.join(group['selected_combos'])
        if metric == 'kill_group':
            ticket = '杀' + group['excluded_combo'] + '（' + ticket + '）'
        return {
            **legs[0], **group,
            'metric': metric, 'metric_label': self._metric_label(metric, 'pc28'),
            'ticket_label': ticket, 'predicted_value': ticket, 'actual_value': actual,
            'prediction_hit': actual in group['selected_combos'],
            'result_type': result_type,
            'result_label': '盈利' if net > 0 else '亏损' if net < 0 else '持平',
            'refund_reason': '；'.join(refunds) or None,
            'odds': None, 'stake_basis': 'per_combo', 'per_combo_amount': legs[0]['stake_amount'],
            'stake_amount': stake, 'payout_amount': payout, 'net_profit': net, 'legs': legs,
        }

    def _build_football_single_record(
        self,
        item: dict,
        event: dict,
        metric: str,
        profit_rule_id: str,
        odds_profile: str,
        bet_strategy: dict,
        bet_step: int
    ) -> Optional[dict]:
        profile = self._get_metric_profile(profit_rule_id, metric, odds_profile, lottery_type='jingcai_football')
        if not profile:
            return None

        meta_payload = event.get('meta_payload') or {}
        prediction_payload = item.get('prediction_payload') or {}
        actual_payload = item.get('actual_payload') or {}
        predicted_value = prediction_payload.get(metric)
        actual_value = actual_payload.get(metric)
        if not football_utils.is_metric_sellable(metric, meta_payload, predicted_value, play_mode='single', allow_settled=True):
            return None
        odds = football_utils.resolve_snapshot_odds(meta_payload, metric, predicted_value)

        if not predicted_value or not actual_value or odds is None or odds <= 0:
            return None

        stake_amount = self._resolve_stake_amount(bet_strategy, bet_step)
        result_type = 'hit' if predicted_value == actual_value else 'miss'
        payout_amount = self._resolve_payout_amount(result_type, odds, stake_amount)
        net_profit = round(payout_amount - stake_amount, 2)

        return {
            'issue_no': item.get('issue_no') or '--',
            'open_time': event.get('event_time') or '--',
            'metric': metric,
            'metric_label': self._metric_label(metric, 'jingcai_football'),
            'profit_rule_id': profit_rule_id,
            'profit_rule_label': self.get_rule_label(profit_rule_id, 'jingcai_football'),
            'ticket_label': self._football_ticket_text(item.get('issue_no'), metric, predicted_value, meta_payload),
            'predicted_value': self._football_display_outcome(metric, predicted_value, meta_payload),
            'actual_value': self._football_display_outcome(metric, actual_value, meta_payload),
            'result_type': result_type,
            'result_label': self._result_label(result_type),
            'refund_reason': None,
            'bet_step': bet_step,
            'bet_step_label': self._bet_step_label(bet_strategy, bet_step),
            'odds': float(odds),
            'stake_amount': round(stake_amount, 2),
            'payout_amount': round(payout_amount, 2),
            'net_profit': net_profit
        }

    def _build_football_parlay_record(
        self,
        items: list[dict],
        event_map: dict[str, dict],
        metric: str,
        profit_rule_id: str,
        odds_profile: str,
        bet_strategy: dict,
        bet_step: int
    ) -> Optional[dict]:
        profile = self._get_metric_profile(profit_rule_id, metric, odds_profile, lottery_type='jingcai_football')
        if not profile:
            return None

        base_metric = FOOTBALL_PARLAY_METRIC_MAP.get(metric)
        if not base_metric:
            return None

        ranked_items = football_utils.rank_prediction_items(items, metric_key=base_metric)
        legs: list[dict] = []
        for item in ranked_items:
            event = event_map.get(item.get('event_key')) or {}
            meta_payload = event.get('meta_payload') or {}
            prediction_payload = item.get('prediction_payload') or {}
            actual_payload = item.get('actual_payload') or {}
            predicted_value = prediction_payload.get(base_metric)
            actual_value = actual_payload.get(base_metric)
            if not football_utils.is_metric_sellable(base_metric, meta_payload, predicted_value, play_mode='parlay', allow_settled=True):
                continue
            odds = football_utils.resolve_snapshot_odds(meta_payload, base_metric, predicted_value)
            if not predicted_value or not actual_value or odds is None or odds <= 0:
                continue
            legs.append({
                'issue_no': item.get('issue_no') or '--',
                'run_key': item.get('run_key') or '--',
                'event_time': event.get('event_time') or '--',
                'predicted_value': predicted_value,
                'actual_value': actual_value,
                'odds': float(odds),
                'meta_payload': meta_payload
            })
            if len(legs) == 2:
                break

        if len(legs) < 2:
            return None

        stake_amount = self._resolve_stake_amount(bet_strategy, bet_step)
        combined_odds = round(legs[0]['odds'] * legs[1]['odds'], 4)
        result_type = 'hit' if all(leg['predicted_value'] == leg['actual_value'] for leg in legs) else 'miss'
        payout_amount = self._resolve_payout_amount(result_type, combined_odds, stake_amount)
        net_profit = round(payout_amount - stake_amount, 2)

        ticket_label = ' + '.join(
            self._football_ticket_text(leg['issue_no'], base_metric, leg['predicted_value'], leg['meta_payload'])
            for leg in legs
        )
        actual_text = ' + '.join(
            self._football_ticket_text(leg['issue_no'], base_metric, leg['actual_value'], leg['meta_payload'])
            for leg in legs
        )

        return {
            'issue_no': legs[0]['run_key'],
            'open_time': max(leg['event_time'] for leg in legs),
            'metric': metric,
            'metric_label': self._metric_label(metric, 'jingcai_football'),
            'profit_rule_id': profit_rule_id,
            'profit_rule_label': self.get_rule_label(profit_rule_id, 'jingcai_football'),
            'ticket_label': ticket_label,
            'predicted_value': '两场全中',
            'actual_value': actual_text,
            'result_type': result_type,
            'result_label': self._result_label(result_type),
            'refund_reason': None,
            'bet_step': bet_step,
            'bet_step_label': self._bet_step_label(bet_strategy, bet_step),
            'odds': combined_odds,
            'stake_amount': round(stake_amount, 2),
            'payout_amount': round(payout_amount, 2),
            'net_profit': net_profit
        }

    def _football_group_time(self, items: list[dict], event_map: dict[str, dict]) -> str:
        times = [
            (event_map.get(item.get('event_key')) or {}).get('event_time')
            for item in items
        ]
        times = [item for item in times if item]
        return max(times) if times else ''

    def _resolve_football_period(self, period_key: Optional[str]) -> dict:
        normalized = str(period_key or DEFAULT_FOOTBALL_PERIOD_KEY).strip().lower()
        if normalized not in FOOTBALL_PERIOD_OPTIONS:
            normalized = DEFAULT_FOOTBALL_PERIOD_KEY

        config = FOOTBALL_PERIOD_OPTIONS[normalized]
        return {
            'key': normalized,
            'label': config['label'],
            'days': config['days'],
            'start': (
                get_current_beijing_time() - timedelta(days=config['days'])
                if isinstance(config['days'], int) and config['days'] > 0
                else None
            )
        }

    def _is_football_time_in_period(self, open_time, period_config: dict) -> bool:
        start = period_config.get('start')
        if start is None:
            return True
        return open_time >= start

    def _build_football_period(self, period_config: dict, open_times: list[str]) -> dict:
        if not open_times:
            return {
                'mode': 'football_history',
                'key': period_config['key'],
                'label': period_config['label'],
                'start_time': '--',
                'end_time': '--',
                'timezone': 'Asia/Shanghai',
                'requested_days': period_config.get('days')
            }

        return {
            'mode': 'football_history',
            'key': period_config['key'],
            'label': period_config['label'],
            'start_time': open_times[0] or '--',
            'end_time': open_times[-1] or '--',
            'timezone': 'Asia/Shanghai',
            'requested_days': period_config.get('days')
        }

    def _football_display_outcome(self, metric: str, outcome: str, meta_payload: dict) -> str:
        if not outcome:
            return '--'
        if metric != 'rqspf':
            return str(outcome)
        handicap_text = str(((meta_payload.get('rqspf') or {}).get('handicap_text') or '')).strip()
        if not handicap_text:
            return str(outcome)
        return f'{outcome}（让{handicap_text}）'

    def _football_ticket_text(self, issue_no: str, metric: str, outcome: str, meta_payload: dict) -> str:
        outcome_text = self._football_display_outcome(metric, outcome, meta_payload)
        return f'{issue_no or "--"} {outcome_text}'

    def _get_metric_profile(self, profit_rule_id: str, metric: str, odds_profile: str, lottery_type: str = 'pc28') -> Optional[dict]:
        rule = self._rule_catalog(lottery_type).get(profit_rule_id)
        if not rule:
            return None
        metric_profiles = rule.get('metrics', {}).get(metric, {})
        default_odds_profile = FOOTBALL_DEFAULT_ODDS_PROFILE if lottery_type == 'jingcai_football' else DEFAULT_ODDS_PROFILE
        return metric_profiles.get(odds_profile) or metric_profiles.get(default_odds_profile)

    def _build_special_flags(self, draw: dict, *, wraparound: bool = True) -> dict:
        return build_pc28_special_flags(draw, wraparound=wraparound)

    def _resolve_refund_aware_result(
        self,
        hit: bool,
        special_flags: dict,
        refund_policy: str
    ) -> tuple[str, Optional[str]]:
        result_type, refund_reason, _odds = settle_pc28_metric(
            hit=hit,
            odds=1.0,
            stake_amount=0.0,
            sum_value=special_flags.get('sum_value'),
            special_flags=special_flags,
            profile={'refund_policy': refund_policy}
        )
        return result_type, refund_reason

    def _combo_odds_for_value(self, combo_value: str, group_odds: dict[str, float]) -> Optional[float]:
        for group_label, config in COMBO_GROUPS.items():
            if combo_value in config['combos']:
                return group_odds.get(group_label)
        return None

    def _resolve_number_odds(self, profile: dict, predicted_number: int) -> float:
        if profile.get('kind') == 'number_map':
            return float((profile.get('odds_map') or {}).get(predicted_number, 0.0))
        return float(profile.get('odds') or 0.0)

    def _resolve_payout_amount(self, result_type: str, odds: float, stake_amount: float) -> float:
        if result_type == 'hit':
            return stake_amount * odds
        if result_type == 'refund':
            return stake_amount
        return 0.0

    def _display_value(self, metric: str, value) -> str:
        if value is None:
            return '--'
        if metric == 'number':
            return str(value).zfill(2)
        return str(value)

    def _result_label(self, result_type: str) -> str:
        mapping = {
            'hit': '命中',
            'refund': '退本金',
            'miss': '未中'
        }
        return mapping.get(result_type, result_type)
