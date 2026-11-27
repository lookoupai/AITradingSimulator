"""PC28 明细保留策略；日历边界统一使用北京时间。"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from utils.timezone import BEIJING_FIXED_TZ


def pc28_retention_policy(
    prediction_retention_days: int,
    draw_retention_days: int,
    *,
    prediction_retention_months: int = 0,
    now: datetime | None = None,
) -> dict:
    # 0 显式选择旧的按天保留模式；拒绝误配置，避免意外缩短保留窗口。
    if type(prediction_retention_months) is not int or not 0 <= prediction_retention_months <= 120:
        raise ValueError('PC28_PREDICTION_RETENTION_MONTHS 必须为 0 至 120 的整数')
    prediction_days = max(1, int(prediction_retention_days or 1))
    draw_days = max(1, int(draw_retention_days or 1))
    current = now if now is not None else datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    today = current.astimezone(BEIJING_FIXED_TZ).date()

    if prediction_retention_months:
        month_index = today.year * 12 + today.month - 1 - (prediction_retention_months - 1)
        year, month_zero = divmod(month_index, 12)
        prediction_cutoff = today.replace(year=year, month=month_zero + 1, day=1)
    else:
        prediction_cutoff = today - timedelta(days=prediction_days)

    return {
        'prediction_retention_mode': 'calendar_months' if prediction_retention_months else 'days',
        'prediction_retention_months': prediction_retention_months,
        'prediction_retention_days': None if prediction_retention_months else prediction_days,
        'configured_prediction_retention_days': prediction_days,
        'draw_retention_days': draw_days,
        'prediction_cutoff_date': prediction_cutoff.isoformat(),
        'draw_cutoff_date': (today - timedelta(days=draw_days)).isoformat(),
    }
