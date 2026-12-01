"""
预测方案执行引擎目录与归一化工具
"""
from __future__ import annotations

from lotteries.registry import normalize_lottery_type


ALLOWED_ENGINE_TYPES = ('ai', 'machine', 'external')
DEFAULT_ENGINE_TYPE = 'ai'
ENGINE_TYPE_LABELS = {
    'ai': 'AI 模型',
    'machine': '机器算法',
    'external': '外部预测'
}
MACHINE_ALGORITHM_CATALOG = {
    'pc28': (
        {
            'key': 'pc28_frequency_v1',
            'label': '频次趋势 V1',
            'description': '基于最近开奖的加权频次、遗漏和组合偏好做 deterministic 预测。'
        },
        {
            'key': 'pc28_omission_reversion_v1',
            'label': '遗漏回补 V1',
            'description': '更重视和值遗漏、冷热切换和组合回补，适合偏反转风格。'
        },
        {
            'key': 'pc28_combo_markov_v1',
            'label': '组合马尔可夫 V1',
            'description': '按大单/大双/小单/小双的历史转移关系预测下一组合，再反推和值。'
        },
        {
            'key': 'pc28_high_ev_combo_v1',
            'label': '高赔组合期望值 V1',
            'description': '按 OK游戏高赔常规结算的全量历史分布固定选择正期望组合，不依赖 AI 模型。'
        },
        {
            'key': 'pc28_theoretical_baseline_v1',
            'label': '理论分布基线 V1',
            'description': '按三球独立均匀的理论概率选单点，并列取较小和值，用于对照其他方案。'
        },
        {
            'key': 'pc28_rule_combo_ev_v1',
            'label': '按结算规则选方向 V1',
            'description': '按所选盈亏规则的常规盘，以 1 单位比较四个组合的理论期望净收益，选择最高方向。'
        },
        {
            'key': 'pc28_combo_bayes_v1',
            'label': '贝叶斯组合概率 V1',
            'description': '将窗口内的组合次数与 200 期理论先验合并，选概率最高的组合，并在组内选理论概率最高的和值。'
        },
        {
            'key': 'pc28_digit_bayes_v1',
            'label': '三球分位贝叶斯 V1',
            'description': '分别平滑三个球位的数字频率，合成和值概率，选取最可能的和值。缺少三球样本时采用理论分布。'
        },
        {
            'key': 'pc28_recent_return_v2',
            'label': '近期组合返还 V2',
            'description': '按所选常规盘逐期结算最近 60 期，最近 20 期加倍，选择加权净返还最高的组合及组内高频和值。'
        },
        {
            'key': 'pc28_combo_bayes_v2',
            'label': '短窗组合贝叶斯 V2',
            'description': '以 4 期理论先验平滑近 20 期的组合频次，最近 5 期加倍，以组内加权频次选和值。'
        },
        {
            'key': 'pc28_position_trend_v2',
            'label': '分球位趋势 V2',
            'description': '统计近 20 期三球各位的数字，最近 5 期加倍，同分选最近出现的数字，三球相加得到和值。'
        },
    ),
    'jingcai_football': (
        {
            'key': 'football_odds_baseline_v1',
            'label': '赔率基线 V1',
            'description': '按市场赔率隐含概率输出胜平负与让球胜平负，不依赖 LLM。'
        },
        {
            'key': 'football_odds_form_weighted_v1',
            'label': '赔率+状态加权 V1',
            'description': '在赔率基线上叠加近期战绩、积分排名、伤停和欧赔变动做稳健修正。'
        },
        {
            'key': 'football_handicap_consistency_v1',
            'label': '让球一致性 V1',
            'description': '更重视让球方向、SPF 与 RQSPF 一致性，以及欧赔/亚盘共振。'
        },
        {
            'key': 'football_value_edge_v1',
            'label': '价值优势 V1',
            'description': '按模型概率相对赔率隐含概率的 edge/EV 筛选，过滤低赔率热门。'
        },
        {
            'key': 'football_pirating_v1',
            'label': 'Pi评级 V1',
            'description': 'Pi Ratings 动态评级从历史比分学习球队攻防水平，按预期净胜球给出胜平负与让球方向，新队退回赔率概率。'
        },
        {
            'key': 'football_dixon_coles_v1',
            'label': '进球分布DC V1',
            'description': 'Dixon-Coles 进球分布模型拟合历史比分，输出胜平负概率并按让球线聚合让球三向概率，新队退回赔率概率。'
        },
    )
}
DEFAULT_MACHINE_ALGORITHMS = {
    'pc28': 'pc28_frequency_v1',
    'jingcai_football': 'football_odds_baseline_v1'
}
USER_ALGORITHM_PREFIX = 'user:'
BUILTIN_ALGORITHM_PREFIX = 'builtin:'


def normalize_engine_type(value) -> str:
    text = str(value or '').strip().lower()
    if text in ALLOWED_ENGINE_TYPES:
        return text
    return DEFAULT_ENGINE_TYPE


def get_engine_type_label(value) -> str:
    normalized = normalize_engine_type(value)
    return ENGINE_TYPE_LABELS.get(normalized, ENGINE_TYPE_LABELS[DEFAULT_ENGINE_TYPE])


def list_machine_algorithms(lottery_type: str) -> list[dict]:
    normalized_lottery_type = normalize_lottery_type(lottery_type)
    return [dict(item) for item in MACHINE_ALGORITHM_CATALOG.get(normalized_lottery_type, ())]


def get_default_machine_algorithm(lottery_type: str) -> str:
    normalized_lottery_type = normalize_lottery_type(lottery_type)
    return DEFAULT_MACHINE_ALGORITHMS.get(normalized_lottery_type, '')


def is_user_algorithm_key(value) -> bool:
    text = str(value or '').strip()
    if not text.startswith(USER_ALGORITHM_PREFIX):
        return False
    return text[len(USER_ALGORITHM_PREFIX):].isdigit()


def get_user_algorithm_id(value) -> int | None:
    if not is_user_algorithm_key(value):
        return None
    return int(str(value).strip()[len(USER_ALGORITHM_PREFIX):])


def normalize_builtin_algorithm_key(value) -> str:
    text = str(value or '').strip()
    if text.startswith(BUILTIN_ALGORITHM_PREFIX):
        return text[len(BUILTIN_ALGORITHM_PREFIX):].strip()
    return text


def normalize_algorithm_key(lottery_type: str, engine_type: str, value) -> str:
    normalized_engine_type = normalize_engine_type(engine_type)
    if normalized_engine_type != 'machine':
        return ''

    options = list_machine_algorithms(lottery_type)
    allowed_keys = {item['key'] for item in options}
    text = str(value or '').strip()
    if is_user_algorithm_key(text):
        return text
    text = normalize_builtin_algorithm_key(text)
    if text in allowed_keys:
        return text
    return get_default_machine_algorithm(lottery_type)


def get_algorithm_label(lottery_type: str, engine_type: str, algorithm_key) -> str:
    normalized_engine_type = normalize_engine_type(engine_type)
    if normalized_engine_type != 'machine':
        return ''

    normalized_key = normalize_algorithm_key(lottery_type, normalized_engine_type, algorithm_key)
    if is_user_algorithm_key(normalized_key):
        return f'用户算法 #{get_user_algorithm_id(normalized_key)}'
    for item in list_machine_algorithms(lottery_type):
        if item['key'] == normalized_key:
            return item['label']
    return normalized_key or '内置算法'


def get_algorithm_description(lottery_type: str, engine_type: str, algorithm_key) -> str:
    normalized_engine_type = normalize_engine_type(engine_type)
    if normalized_engine_type == 'external':
        return '采用绑定外部来源发布的预测结果。'
    if normalized_engine_type != 'machine':
        return '按模型与提示词动态生成预测结果。'

    normalized_key = normalize_algorithm_key(lottery_type, normalized_engine_type, algorithm_key)
    if is_user_algorithm_key(normalized_key):
        return '使用当前用户自定义算法定义执行预测。'
    for item in list_machine_algorithms(lottery_type):
        if item['key'] == normalized_key:
            return str(item.get('description') or '').strip()
    return '使用平台内置机器算法执行预测。'


def uses_ai_engine(predictor: dict | None) -> bool:
    return normalize_engine_type((predictor or {}).get('engine_type')) == 'ai'


def resolve_execution_label(predictor: dict | None) -> str:
    predictor = predictor or {}
    lottery_type = normalize_lottery_type(predictor.get('lottery_type'))
    engine_type = normalize_engine_type(predictor.get('engine_type'))
    if engine_type == 'machine':
        return (
            str(predictor.get('algorithm_label') or '').strip()
            or get_algorithm_label(lottery_type, engine_type, predictor.get('algorithm_key'))
            or '内置机器算法'
        )
    if engine_type == 'external':
        return (
            str(predictor.get('external_model_name') or '').strip()
            or str(predictor.get('external_model_key') or '').strip()
            or '外部预测'
        )
    return str(predictor.get('model_name') or '').strip() or '--'


def resolve_execution_description(predictor: dict | None) -> str:
    predictor = predictor or {}
    lottery_type = normalize_lottery_type(predictor.get('lottery_type'))
    engine_type = normalize_engine_type(predictor.get('engine_type'))
    if engine_type == 'machine':
        return get_algorithm_description(lottery_type, engine_type, predictor.get('algorithm_key'))
    if engine_type == 'external':
        source_name = str(predictor.get('external_source_name') or '').strip()
        model_name = str(predictor.get('external_model_name') or '').strip()
        if source_name and model_name:
            return f'使用外部预测源“{source_name}”的“{model_name}”模型产出预测。'
        return '使用管理员接入的外部预测源产出预测。'

    method_name = str(predictor.get('prediction_method') or '').strip()
    if method_name:
        return f'按当前模型与提示词执行，策略说明为“{method_name}”。'
    return '按当前模型与提示词动态生成预测结果。'
