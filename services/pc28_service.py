"""
PC28 数据服务
"""
from __future__ import annotations

import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Optional

import requests

import config
from utils.pc28 import derive_pc28_attributes, next_issue_no, parse_pc28_number
from services.pc28_trusted_draw import Draw, accepted_draws, target_issue
from utils.timezone import get_current_beijing_time_str, parse_beijing_time


class PC28Service:
    """封装 PC28 公开数据接口，并在官方源异常时回退备用源"""

    def __init__(
        self,
        base_url: str = config.PC28_API_BASE_URL,
        timeout: int = config.PC28_REQUEST_TIMEOUT,
        dashboard_official_timeout: float = config.PC28_DASHBOARD_OFFICIAL_TIMEOUT,
        dashboard_official_cooldown_seconds: int = config.PC28_DASHBOARD_OFFICIAL_COOLDOWN_SECONDS,
        dashboard_official_failure_threshold: int = config.PC28_DASHBOARD_OFFICIAL_FAILURE_THRESHOLD,
        recent_source_order: tuple[str, ...] = config.PC28_RECENT_SOURCE_ORDER,
        jnd_recent_url: str = config.PC28_JND_RECENT_URL,
        feiji_recent_url: str = config.PC28_FEIJI_RECENT_URL
    ):
        self.base_url = base_url.rstrip('/')
        self.timeout = timeout
        self.dashboard_official_timeout = max(0.2, float(dashboard_official_timeout))
        self.dashboard_official_cooldown_seconds = max(0, int(dashboard_official_cooldown_seconds))
        self.dashboard_official_failure_threshold = max(1, int(dashboard_official_failure_threshold))
        self.recent_source_order = tuple(recent_source_order or ('official', 'jnd', 'feiji'))
        self.jnd_recent_url = jnd_recent_url
        self.feiji_recent_url = feiji_recent_url
        self._official_dashboard_cooldown_until = 0.0
        self._official_dashboard_failure_count = 0
        self._official_dashboard_failure_lock = threading.Lock()
        # 复用连接可省去每次请求的 TLS 握手，官方源单次耗时能降约四成
        self._session = requests.Session()
        self.trusted_execution_enabled = (
            __import__('os').getenv('PC28_TRUSTED_SIMULATOR_EXECUTION', '').strip().lower()
            in {'1', 'true', 'yes', 'on'}
        )

    def _http_get(self, url: str, params: Optional[dict] = None, timeout: Optional[float] = None) -> requests.Response:
        return self._session.get(
            url,
            params=params or {},
            timeout=self.timeout if timeout is None else timeout
        )

    def _request_json(self, path: str, params: Optional[dict] = None, timeout: Optional[float] = None) -> dict:
        response = self._http_get(f'{self.base_url}/{path.lstrip("/")}', params=params, timeout=timeout)
        response.raise_for_status()
        payload = response.json()

        if payload.get('message') != 'success':
            raise ValueError(f'PC28 API 返回失败: {payload}')

        return payload

    def _request_public_json(self, url: str, params: Optional[dict] = None, timeout: Optional[float] = None) -> Any:
        response = self._http_get(url, params=params, timeout=timeout)
        response.raise_for_status()
        return response.json()

    def _is_official_dashboard_cooled_down(self) -> bool:
        return time.monotonic() < self._official_dashboard_cooldown_until

    def _mark_official_dashboard_failure(self, critical: bool = True) -> None:
        if not critical:
            return
        with self._official_dashboard_failure_lock:
            self._official_dashboard_failure_count += 1
            if self._official_dashboard_failure_count < self.dashboard_official_failure_threshold:
                return
            if self.dashboard_official_cooldown_seconds <= 0:
                return
            self._official_dashboard_cooldown_until = time.monotonic() + self.dashboard_official_cooldown_seconds

    def _clear_official_dashboard_failure(self) -> None:
        with self._official_dashboard_failure_lock:
            self._official_dashboard_failure_count = 0
            self._official_dashboard_cooldown_until = 0.0

    def _request_official_dashboard_json(self, path: str, params: Optional[dict] = None, critical: bool = True) -> dict:
        if self._is_official_dashboard_cooled_down():
            raise RuntimeError('官方源熔断窗口内暂不请求')
        try:
            payload = self._request_json(path, params=params, timeout=self.dashboard_official_timeout)
        except Exception:
            self._mark_official_dashboard_failure(critical=critical)
            raise
        self._clear_official_dashboard_failure()
        return payload

    def fetch_recent_draws(self, limit: int = 50) -> list[dict]:
        """获取最新开奖号，优先官方源，失败时自动回退备用源"""
        draws, _ = self._fetch_recent_draws_with_source(limit=limit)
        return draws

    def _fetch_recent_draws_with_source(self, limit: int = 50, dashboard_mode: bool = False) -> tuple[list[dict], str]:
        limit = max(1, min(limit, 100))
        errors = []

        for source in self.recent_source_order:
            if source == 'official':
                if dashboard_mode and self._is_official_dashboard_cooled_down():
                    errors.append('official: 熔断窗口内跳过')
                    continue
                fetcher = lambda current_limit: self._fetch_official_recent_draws(current_limit, dashboard_mode=dashboard_mode)
            elif source == 'jnd':
                fetcher = self._fetch_jnd_recent_draws
            elif source == 'feiji':
                fetcher = self._fetch_feiji_recent_draws
            else:
                errors.append(f'{source}: 未知数据源')
                continue

            try:
                draws = fetcher(limit)
                if draws:
                    return draws, source
                errors.append(f'{source}: 返回空数据')
            except Exception as exc:
                errors.append(f'{source}: {exc}')

        raise RuntimeError(f'PC28 最近开奖接口全部不可用: {" | ".join(errors)}')

    def _fetch_official_recent_draws(self, limit: int, dashboard_mode: bool = False) -> list[dict]:
        if dashboard_mode:
            payload = self._request_official_dashboard_json('api/kj.json', {'nbr': limit})
        else:
            payload = self._request_json('api/kj.json', {'nbr': limit})
        return self._normalize_draw_list(payload.get('data') or [], source='official')

    def _fetch_jnd_recent_draws(self, limit: int) -> list[dict]:
        payload = self._request_public_json(self.jnd_recent_url, {'limit': limit})
        if not isinstance(payload, list):
            raise ValueError(f'JND28 recent 接口返回格式异常: {payload}')
        return self._normalize_draw_list(payload, source='jnd')

    def _fetch_feiji_recent_draws(self, limit: int) -> list[dict]:
        payload = self._request_public_json(self.feiji_recent_url, {'limit': limit, 'offset': 0})
        data = payload.get('data') if isinstance(payload, dict) else None
        if not isinstance(data, list):
            raise ValueError(f'Feiji28 latest 接口返回格式异常: {payload}')
        return self._normalize_draw_list(data, source='feiji')

    def _fetch_official_keno_snapshot(self, dashboard_mode: bool = False) -> dict:
        """只请求官方快照接口，失败时抛出异常交由调用方回退"""
        if dashboard_mode:
            payload = self._request_official_dashboard_json('api/keno.json', {'nbr': 1})
        else:
            payload = self._request_json('api/keno.json', {'nbr': 1})
        data = payload.get('data') or []
        latest = data[0] if data else {}
        latest_issue_no = str(latest.get('nbr') or '').strip() or None

        return {
            'countdown': str(payload.get('countdown') or '00:00:00'),
            'latest_issue_no': latest_issue_no,
            'next_issue_no': next_issue_no(latest_issue_no),
            'raw_item': latest
        }

    def _build_keno_fallback_snapshot(self, recent_draws: Optional[list[dict]], error: Exception) -> dict:
        draws = recent_draws or self.fetch_recent_draws(limit=1)
        latest_draw = draws[0] if draws else None
        latest_issue_no = str((latest_draw or {}).get('issue_no') or '').strip() or None
        if not latest_issue_no:
            raise RuntimeError(f'PC28 快照接口不可用，且无法从最近开奖推导下一期期号: {error}') from error

        return {
            'countdown': '--:--:--',
            'latest_issue_no': latest_issue_no,
            'next_issue_no': next_issue_no(latest_issue_no),
            'raw_item': latest_draw,
            'warning': '官方快照接口不可用，已按最近开奖推导下一期期号'
        }

    def fetch_keno_snapshot(self, recent_draws: Optional[list[dict]] = None, dashboard_mode: bool = False) -> dict:
        """获取当前期倒计时与期号快照"""
        try:
            return self._fetch_official_keno_snapshot(dashboard_mode=dashboard_mode)
        except Exception as exc:
            return self._build_keno_fallback_snapshot(recent_draws, exc)

    def fetch_omission_stats(self, dashboard_mode: bool = False) -> dict:
        """获取遗漏统计"""
        try:
            if dashboard_mode:
                payload = self._request_official_dashboard_json('api/yl.json', critical=False)
            else:
                payload = self._request_json('api/yl.json')
            return payload.get('data') or {}
        except Exception:
            return {}

    def fetch_today_stats(self, dashboard_mode: bool = False) -> dict:
        """获取今日统计"""
        try:
            if dashboard_mode:
                payload = self._request_official_dashboard_json('api/yk.json', critical=False)
            else:
                payload = self._request_json('api/yk.json')
            return payload.get('data') or {}
        except Exception:
            return {}

    def fetch_preview(self, dashboard_mode: bool = False) -> dict:
        """获取聚合预览接口"""
        try:
            if dashboard_mode:
                payload = self._request_official_dashboard_json('api/preview.json', critical=False)
            else:
                payload = self._request_json('api/preview.json')
            return payload.get('data') or {}
        except Exception:
            return {}

    def sync_recent_draws(self, db, limit: int = 120) -> list[dict]:
        """同步最近开奖；可信执行模式先验证锚点和跨源证据。"""
        draws, source = self._fetch_recent_draws_with_source(limit=limit)
        if not self.trusted_execution_enabled:
            db.upsert_draws('pc28', draws)
            return draws
        return self.accept_recent_draws(db, draws, source=source)

    def accept_recent_draws(self, db, draws, *, source, now=None):
        now = now or datetime.now(timezone.utc)
        anchor = db.get_pc28_trusted_draw()
        _, candidate = accepted_draws(anchor, draws, (), now=now)
        anchor_stamp = Draw.parse(anchor)
        seen = [stamp for row in draws if (stamp := Draw.parse(row)) is not None]
        needs_comparison = anchor_stamp is None or (
            candidate == anchor_stamp and any(
                stamp.opened > anchor_stamp.opened and stamp.issue > anchor_stamp.issue for stamp in seen
            )
        )
        corroboration = []
        if needs_comparison:
            for alternate, fetcher in (
                ('jnd', self._fetch_jnd_recent_draws),
                ('feiji', self._fetch_feiji_recent_draws),
                ('official', self._fetch_official_recent_draws),
            ):
                if alternate == source:
                    continue
                try:
                    rows = fetcher(100)
                except (ValueError, RuntimeError, requests.RequestException):
                    continue
                _, confirmed = accepted_draws(anchor, draws, rows, now=now)
                if confirmed is not None and confirmed != anchor_stamp:
                    corroboration = rows
                    source = f'{source}+{alternate}'
                    break
        accepted = db.store_pc28_verified_draws(draws, corroboration, source=source, now=now)
        anchor = db.get_pc28_trusted_draw()
        if anchor and not anchor.get('combo') and any(
            str(row.get('issue_no') or '') == str(anchor.get('issue_no') or '') for row in accepted
        ):
            full_anchor = db.get_draw_by_issue('pc28', str(anchor['issue_no']))
            if full_anchor:
                accepted = [
                    full_anchor if str(row.get('issue_no') or '') == str(anchor['issue_no']) else row
                    for row in accepted
                ]
        accepted_issues = {str(row['issue_no']) for row in accepted}
        # Log a rejected head/new row, not the normal unchanged tail on bootstrap.
        rejected = sorted({
            stamp.issue for stamp in seen if str(stamp.issue) not in accepted_issues
            and (anchor_stamp is None or stamp.issue >= anchor_stamp.issue)
        })
        if rejected:
            logging.getLogger('ai_trading_simulator.runtime').warning(
                'PC28 draw validation: source=%s anchor=%s rejected=%s',
                source, anchor_stamp.issue if anchor_stamp else None, rejected[-5:],
            )
        return accepted

    def get_execution_target(self, db, *, now=None, min_remaining=40):
        return target_issue(db.get_pc28_trusted_draw(), now=now, min_remaining=min_remaining)

    def build_overview(self, history_limit: int = 20) -> dict:
        """构建前端公开总览数据"""
        # 总览需要 5 个官方接口，串行时页面要等 3 秒以上，因此并发发起；
        # 本轮已发出的请求不会被同轮的失败短路，熔断主要作用于下一轮。
        with ThreadPoolExecutor(max_workers=5) as executor:
            draws_future = executor.submit(
                self._fetch_recent_draws_with_source, limit=history_limit, dashboard_mode=True
            )
            keno_future = executor.submit(self._fetch_official_keno_snapshot, dashboard_mode=True)
            omission_future = executor.submit(self.fetch_omission_stats, dashboard_mode=True)
            today_future = executor.submit(self.fetch_today_stats, dashboard_mode=True)
            preview_future = executor.submit(self.fetch_preview, dashboard_mode=True)

            draws, recent_source = draws_future.result()
            try:
                keno_snapshot = keno_future.result()
            except Exception as exc:
                keno_snapshot = self._build_keno_fallback_snapshot(draws[:1], exc)
            omission_stats = omission_future.result()
            today_stats = today_future.result()
            preview = preview_future.result()

        latest_draw = draws[0] if draws else None
        next_issue = self._resolve_next_issue_no(
            keno_snapshot.get('next_issue_no'),
            next_issue_no(latest_draw['issue_no']) if latest_draw else None
        )
        warnings = []
        if recent_source != 'official':
            warnings.append(f'官方开奖接口不可用，已回退到{self._get_source_label(recent_source)}')
        if keno_snapshot.get('warning'):
            warnings.append(keno_snapshot['warning'])

        overview = {
            'lottery_type': 'pc28',
            'latest_draw': latest_draw,
            'next_issue_no': next_issue,
            'countdown': keno_snapshot.get('countdown', '00:00:00'),
            'recent_draws': draws,
            'recent_source': recent_source,
            'omission_preview': self._build_omission_preview(omission_stats),
            'today_preview': self._build_today_preview(today_stats),
            'preview': preview,
            'generated_at': get_current_beijing_time_str()
        }
        if warnings:
            overview['warning'] = '；'.join(dict.fromkeys(warnings))
        return overview

    def _resolve_next_issue_no(self, *candidates: Optional[str]) -> Optional[str]:
        valid_candidates = []
        for candidate in candidates:
            text = str(candidate or '').strip()
            if text.isdigit():
                valid_candidates.append(text)

        if not valid_candidates:
            return None

        return max(valid_candidates, key=lambda value: int(value))

    def _normalize_draw_list(self, items: list[dict], source: str) -> list[dict]:
        draws = []
        for item in items:
            normalized = self._normalize_draw(item, source=source)
            if normalized:
                draws.append(normalized)
        return draws

    def _normalize_draw(self, item: dict, source: str = 'official') -> Optional[dict]:
        issue_no = ''
        result_number = None
        draw_date = ''
        draw_time = ''
        open_time = ''

        if source == 'official':
            issue_no = str(item.get('nbr') or '').strip()
            result_number = parse_pc28_number(item.get('num'))
            if result_number is None:
                result_number = parse_pc28_number(item.get('number'))
            draw_date = str(item.get('date') or '').strip()
            draw_time = str(item.get('time') or '').strip()
            open_time = ' '.join(part for part in [draw_date, draw_time] if part).strip()
        elif source == 'jnd':
            issue_no = str(item.get('draw_number') or '').strip()
            result_number = parse_pc28_number(item.get('canada28_result'))
            draw_date, draw_time, open_time = self._split_datetime_parts(item.get('draw_date'))
        elif source == 'feiji':
            issue_no = str(item.get('draw_nbr') or '').strip()
            result_number = parse_pc28_number(item.get('final_sum'))
            draw_date, draw_time, open_time = self._extract_feiji_open_time(item)
        else:
            raise ValueError(f'不支持的 PC28 开奖数据源: {source}')

        if not issue_no or result_number is None:
            return None

        normalized = derive_pc28_attributes(result_number)

        return {
            'issue_no': issue_no,
            'draw_date': draw_date,
            'draw_time': draw_time,
            'open_time': open_time,
            'result_number': normalized['result_number'],
            'result_number_text': normalized['result_number_text'],
            'big_small': normalized['big_small'],
            'odd_even': normalized['odd_even'],
            'combo': normalized['combo'],
            'source_payload': json.dumps(item, ensure_ascii=False)
        }

    def _split_datetime_parts(self, value: Any) -> tuple[str, str, str]:
        text = str(value or '').strip()
        if not text:
            return '', '', ''

        parsed = parse_beijing_time(text)
        if parsed:
            return (
                parsed.strftime('%Y-%m-%d'),
                parsed.strftime('%H:%M:%S'),
                parsed.strftime('%Y-%m-%d %H:%M:%S')
            )

        return '', '', text

    def _extract_feiji_open_time(self, item: dict) -> tuple[str, str, str]:
        created_at = item.get('created_at')
        if created_at:
            return self._split_datetime_parts(created_at)

        draw_date = str(item.get('draw_date') or '').strip()
        draw_time = str(item.get('draw_time') or '').strip()
        if draw_date and draw_time:
            date_text = draw_date[:10]
            parsed = parse_beijing_time(f'{date_text} {draw_time}')
            if parsed:
                return (
                    parsed.strftime('%Y-%m-%d'),
                    parsed.strftime('%H:%M:%S'),
                    parsed.strftime('%Y-%m-%d %H:%M:%S')
                )
            return date_text, draw_time, f'{date_text} {draw_time}'

        return '', '', ''

    def _get_source_label(self, source: str) -> str:
        labels = {
            'official': '官方源',
            'jnd': 'JND28',
            'feiji': 'Feiji28'
        }
        return labels.get(source, source)

    def _build_omission_preview(self, stats: dict) -> dict:
        number_items = []
        for key, value in (stats or {}).items():
            label = str(key).strip()
            if label.isdigit():
                number_items.append({
                    'label': label.zfill(2),
                    'value': int(value)
                })

        number_items.sort(key=lambda item: item['value'], reverse=True)

        groups = {}
        for label in ['大', '小', '单', '双', '大单', '大双', '小单', '小双']:
            if label in stats:
                groups[label] = int(stats[label])

        return {
            'top_numbers': number_items[:6],
            'groups': groups
        }

    def _build_today_preview(self, stats: dict) -> dict:
        summary_keys = ['总期数', '大', '小', '单', '双', '大单', '大双', '小单', '小双']
        summary = {
            key: int(stats[key]) for key in summary_keys if key in stats and str(stats[key]).isdigit()
        }

        hot_numbers = []
        for key, value in (stats or {}).items():
            label = str(key).strip()
            if label.isdigit():
                hot_numbers.append({
                    'label': label.zfill(2),
                    'value': int(value)
                })

        hot_numbers.sort(key=lambda item: item['value'], reverse=True)

        return {
            'summary': summary,
            'hot_numbers': hot_numbers[:6]
        }
