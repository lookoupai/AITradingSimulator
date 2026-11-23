"""
AI 预测调用与响应解析
"""
from __future__ import annotations

import json
import re
import threading
import time
from typing import Optional
from urllib.parse import urlparse

import httpx
import requests
from openai import APIConnectionError, APIError, OpenAI
from requests import RequestException

import config
from services.prediction_guard import AIPredictionError
from utils.pc28 import (
    build_combo,
    derive_pc28_attributes,
    normalize_big_small,
    normalize_api_mode,
    normalize_combo,
    normalize_injection_mode,
    normalize_odd_even,
    parse_pc28_triplet,
    normalize_target_list,
    parse_pc28_number
)
from utils.timezone import get_current_beijing_time, get_current_beijing_time_str


class AIPredictor:
    """基于 OpenAI 兼容接口的 PC28 预测器"""

    _gateway_capability_cache: dict[tuple[str, str, str], dict] = {}
    _gateway_capability_cache_lock = threading.Lock()
    _gateway_capability_cache_ttl_seconds = 24 * 60 * 60
    _preferred_base_url_cache: dict[tuple[str, str, str], dict] = {}
    _preferred_base_url_cache_lock = threading.Lock()
    _preferred_base_url_cache_ttl_seconds = max(
        300,
        int(getattr(config, 'AI_GATEWAY_PREFERRED_BASE_URL_TTL_SECONDS', 21600))
    )

    def __init__(
        self,
        api_key: str,
        api_url: str,
        model_name: str,
        api_mode: str = 'auto',
        temperature: float = 0.7
    ):
        self.api_key = api_key
        self.api_url = api_url.rstrip('/')
        self.model_name = model_name
        self.api_mode = normalize_api_mode(api_mode)
        self.temperature = temperature
        self.connect_timeout_seconds = max(1.0, float(getattr(config, 'AI_GATEWAY_CONNECT_TIMEOUT', 10)))
        self.read_timeout_seconds = max(5.0, float(getattr(config, 'AI_GATEWAY_READ_TIMEOUT', 35)))
        if self._is_slow_reasoning_model():
            self.read_timeout_seconds = max(
                self.read_timeout_seconds,
                float(getattr(config, 'AI_GATEWAY_REASONING_READ_TIMEOUT', 90))
            )
        self.transport_attempts = max(1, int(getattr(config, 'AI_GATEWAY_TRANSPORT_ATTEMPTS', 2)))
        self._preferred_base_url_cache_ttl_seconds = max(
            300,
            int(getattr(config, 'AI_GATEWAY_PREFERRED_BASE_URL_TTL_SECONDS', 21600))
        )
        self.prediction_cutoff_buffer_seconds = max(
            0,
            int(getattr(config, 'PC28_PREDICTION_CUTOFF_BUFFER_SECONDS', 20))
        )
        self.prediction_min_request_window_seconds = max(
            1,
            int(getattr(config, 'PC28_PREDICTION_MIN_REQUEST_WINDOW_SECONDS', 8))
        )

    def predict_next_issue(self, context: dict, predictor_config: dict) -> tuple[dict, str, str]:
        """预测下一期开奖结果"""
        prompt = self._build_prompt(context, predictor_config)
        last_error = AIPredictionError('AI 未返回有效预测')
        last_response = ''
        last_finish_reason = 'unknown'
        max_output_tokens = self._prediction_max_output_tokens()
        try:
            request_time_budget_seconds = self._resolve_prediction_request_budget_seconds(context)
        except Exception as exc:
            raise self._attach_prediction_debug_context(
                self._normalize_ai_exception(exc),
                raw_response='',
                prompt_snapshot=prompt,
                finish_reason='deadline_guard'
            )
        prediction_started_at = time.monotonic()

        for _ in range(3):
            iteration_request_budget_seconds = self._remaining_request_time_budget(
                request_time_budget_seconds,
                prediction_started_at
            )
            self._ensure_viable_prediction_request_window(
                countdown=context.get('countdown'),
                request_time_budget_seconds=iteration_request_budget_seconds
            )
            try:
                result = self._call_llm_with_metadata(
                    prompt,
                    max_output_tokens=max_output_tokens,
                    json_output=True,
                    request_time_budget_seconds=iteration_request_budget_seconds
                )
                raw_response = result['raw_response']
                last_response = raw_response
                last_finish_reason = str(result.get('finish_reason') or 'unknown')
                try:
                    prediction = self._parse_response(
                        raw_response=raw_response,
                        expected_issue_no=context.get('next_issue_no'),
                        requested_targets=predictor_config.get('prediction_targets')
                    )
                except Exception as parse_error:
                    repaired = self._attempt_prediction_repair(
                        raw_response=raw_response,
                        prompt_snapshot=prompt,
                        expected_issue_no=context.get('next_issue_no'),
                        requested_targets=predictor_config.get('prediction_targets'),
                        request_time_budget_seconds=iteration_request_budget_seconds
                    )
                    if repaired is not None:
                        return repaired['prediction'], repaired['raw_response'], prompt
                    raise parse_error
                if self._has_effective_prediction(prediction, predictor_config.get('prediction_targets')):
                    return prediction, raw_response, prompt
                last_error = AIPredictionError(
                    f'AI 返回内容无法解析为有效预测，finish_reason={last_finish_reason}',
                    category='parse'
                )
            except Exception as exc:
                last_error = self._normalize_ai_exception(exc)
                if last_error.category in {'transport', 'deadline'}:
                    break

        if last_response:
            failure = AIPredictionError(
                f'{str(last_error)}；原始响应：{last_response[:300]}',
                category=getattr(last_error, 'category', 'ai_error')
            )
            raise self._attach_prediction_debug_context(
                failure,
                raw_response=last_response,
                prompt_snapshot=prompt,
                finish_reason=last_finish_reason
            )
        raise self._attach_prediction_debug_context(
            last_error,
            raw_response=last_response,
            prompt_snapshot=prompt,
            finish_reason=last_finish_reason
        )

    def run_connectivity_test(self) -> dict:
        """测试模型连通性与基础输出能力"""
        test_prompt = 'Return a minimal JSON object only: {"status":"ok"}'
        result = self._call_llm_with_metadata(test_prompt)
        raw_response = result['raw_response']
        preview = raw_response.strip()
        return {
            'success': bool(preview),
            'api_mode': result['api_mode'],
            'response_model': result['response_model'],
            'finish_reason': result['finish_reason'],
            'latency_ms': result['latency_ms'],
            'raw_response': raw_response,
            'response_preview': preview[:200]
        }

    def run_prompt_optimization(self, optimization_prompt: str) -> dict:
        """调用当前模型生成提示词优化建议"""
        result = self._call_llm_with_metadata(
            optimization_prompt,
            system_prompt='你是 PC28 提示词优化助手。你必须只输出单个 JSON 对象。',
            max_output_tokens=1800,
            json_output=True
        )
        try:
            payload = self._extract_json_object(result['raw_response'])
        except Exception as exc:
            raise self._normalize_ai_exception(exc, default_category='parse') from exc
        return {
            'api_mode': result['api_mode'],
            'response_model': result['response_model'],
            'finish_reason': result['finish_reason'],
            'latency_ms': result['latency_ms'],
            'raw_response': result['raw_response'],
            'payload': payload
        }

    def run_json_task(
        self,
        prompt: str,
        system_prompt: str,
        max_output_tokens: int = 1800
    ) -> dict:
        """执行一个通用 JSON 生成任务"""
        result = self._call_llm_with_metadata(
            prompt,
            system_prompt=system_prompt,
            max_output_tokens=max_output_tokens,
            json_output=True
        )
        try:
            payload = self._extract_json_payload(result['raw_response'])
        except Exception as exc:
            normalized_error = self._normalize_ai_exception(exc, default_category='parse')
            raise self._attach_prediction_debug_context(
                normalized_error,
                raw_response=result.get('raw_response', ''),
                prompt_snapshot=prompt,
                finish_reason=result.get('finish_reason')
            ) from exc
        return {
            'api_mode': result['api_mode'],
            'response_model': result['response_model'],
            'finish_reason': result['finish_reason'],
            'latency_ms': result['latency_ms'],
            'raw_response': result['raw_response'],
            'payload': payload
        }

    def run_text_task(
        self,
        prompt: str,
        system_prompt: str,
        max_output_tokens: int = 1800,
        request_time_budget_seconds: Optional[float] = None
    ) -> dict:
        """执行一个通用文本生成任务，不强制 JSON 输出。"""
        result = self._call_llm_with_metadata(
            prompt,
            system_prompt=system_prompt,
            max_output_tokens=max_output_tokens,
            json_output=False,
            request_time_budget_seconds=request_time_budget_seconds
        )
        return {
            'api_mode': result['api_mode'],
            'response_model': result['response_model'],
            'finish_reason': result['finish_reason'],
            'latency_ms': result['latency_ms'],
            'raw_response': result['raw_response']
        }

    def _prediction_max_output_tokens(self) -> int:
        if self._is_explicit_non_thinking_mode():
            return 600
        if self._is_slow_reasoning_model():
            return 3200
        return 1800

    def _prediction_repair_max_output_tokens(self) -> int:
        if self._is_explicit_non_thinking_mode():
            return 400
        return 800

    def _build_prompt(self, context: dict, predictor_config: dict) -> str:
        targets = normalize_target_list(predictor_config.get('prediction_targets'))
        target_labels = [self._target_label(target) for target in targets]
        method_name = predictor_config.get('prediction_method') or '自定义策略'
        custom_prompt = (predictor_config.get('system_prompt') or '').strip()
        data_injection_mode = normalize_injection_mode(predictor_config.get('data_injection_mode'))
        prompt_variables = self._build_prompt_variables(context, predictor_config, data_injection_mode)
        rendered_custom_prompt = self._render_prompt_template(custom_prompt, prompt_variables)
        placeholders_used = self._contains_placeholder(custom_prompt, prompt_variables)
        default_data_block = prompt_variables['default_data_block']

        return f"""你正在为加拿大28（PC28）预测下一期结果。

基础要求：
1. 只能基于我提供的历史数据、遗漏统计、今日统计和自定义策略做分析。
2. 预测目标：{', '.join(target_labels)}。
3. 预测期号：{context.get('next_issue_no') or '未知'}。
4. 你必须输出严格 JSON，不要输出 Markdown，不要输出解释性前缀。
5. 如果不确定某个字段，请输出 null，不要编造。
6. confidence 取值 0-1。
7. 你必须输出 predicted_number，且为 0-27 的有效和值；其余玩法可围绕该号码推导。

方案信息：
- 方案名称：{predictor_config.get('name', '')}
- 预测方法：{method_name}
- 历史窗口：最近 {prompt_variables['history_window']} 期
- 数据注入模式：{self._injection_mode_label(data_injection_mode)}
- 下一期倒计时：{context.get('countdown', '00:00:00')}
 - 当前北京时间：{prompt_variables['current_time_beijing']}
 - 下一期期号：{prompt_variables['next_issue_no']}

用户自定义策略提示词：
{rendered_custom_prompt or '无，按常规统计与模式识别进行分析'}

平台数据输入：
{default_data_block if not placeholders_used else '你在自定义提示词中已经使用了占位符，平台不再重复附加默认数据块。'}

输出 JSON 字段（只允许以下字段，实际值必须根据本次输入重新判断）：
- issue_no（字符串，固定为 {context.get('next_issue_no') or '未知'}）
- predicted_number（0-27 的整数）
- predicted_big_small（大或小）
- predicted_odd_even（单或双）
- predicted_combo（大单、大双、小单或小双）
- confidence（0-1 的小数）
- reasoning_summary（不超过 30 个字）

执行约束（优先级最高）：
- 禁止输出分析步骤、历史数据复述、计算过程、思考草稿或 Markdown。
- 不要解释“如何预测”，直接把最终结果填入 JSON。
- 如果输出预算不足，优先完成 JSON，不要继续扩写 reasoning_summary。

现在开始，仅输出 JSON。"""

    def _build_prompt_variables(self, context: dict, predictor_config: dict, injection_mode: str) -> dict:
        recent_draws = context.get('recent_draws') or []
        omission_preview = context.get('omission_preview') or {}
        today_preview = context.get('today_preview') or {}
        preview = context.get('preview') or {}
        beijing_now = get_current_beijing_time()
        beijing_now_str = context.get('current_time_beijing') or get_current_beijing_time_str()

        draw_summary_lines = []
        draw_csv_lines = ['期号, 数字1, 数字2, 数字3, 和值']
        draw_json_items = []

        for draw in recent_draws:
            triplet = parse_pc28_triplet(self._extract_draw_number_expression(draw))
            draw_summary_lines.append(
                f"- 第{draw['issue_no']}期: {draw['result_number_text']} ({draw['big_small']}/{draw['odd_even']}/{draw['combo']})"
            )

            if len(triplet) == 3:
                draw_csv_lines.append(
                    f"{draw['issue_no']}, {triplet[0]}, {triplet[1]}, {triplet[2]}, {draw['result_number']}"
                )
                draw_json_items.append({
                    'issue_no': draw['issue_no'],
                    'num1': triplet[0],
                    'num2': triplet[1],
                    'num3': triplet[2],
                    'sum': draw['result_number']
                })
            else:
                draw_csv_lines.append(
                    f"{draw['issue_no']}, , , , {draw['result_number']}"
                )
                draw_json_items.append({
                    'issue_no': draw['issue_no'],
                    'num1': None,
                    'num2': None,
                    'num3': None,
                    'sum': draw['result_number']
                })

        omission_lines = [
            f"{item['label']} 已遗漏 {item['value']} 期"
            for item in omission_preview.get('top_numbers', [])[:10]
        ]

        today_summary = today_preview.get('summary', {})
        today_lines = [f"{key}: {value}" for key, value in today_summary.items()]

        preview_lines = []
        dragon_summary = preview.get('dragon') or {}
        for key, value in dragon_summary.items():
            if isinstance(value, (str, int, float)):
                preview_lines.append(f"{key}: {value}")

        default_data_block = self._build_default_data_block(
            injection_mode=injection_mode,
            draw_summary_lines=draw_summary_lines,
            draw_csv_lines=draw_csv_lines,
            omission_lines=omission_lines,
            today_lines=today_lines,
            preview_lines=preview_lines,
            current_time_beijing=beijing_now_str,
            next_issue_no=context.get('next_issue_no') or '未知',
            countdown=context.get('countdown', '00:00:00')
        )

        return {
            'prediction_targets': ', '.join(self._target_label(target) for target in normalize_target_list(predictor_config.get('prediction_targets'))),
            'history_window': str(len(recent_draws)),
            'next_issue_no': str(context.get('next_issue_no') or '未知'),
            'countdown': str(context.get('countdown', '00:00:00')),
            'current_time_beijing': beijing_now_str,
            'current_year': str(beijing_now.year),
            'current_month': str(beijing_now.month),
            'current_day': str(beijing_now.day),
            'current_hour': str(beijing_now.hour),
            'current_minute': str(beijing_now.minute),
            'recent_draws_summary': '\n'.join(draw_summary_lines) or '- 暂无历史数据',
            'recent_draws_csv': '\n'.join(draw_csv_lines),
            'recent_draws_json': json.dumps(draw_json_items, ensure_ascii=False),
            'omission_summary': '\n'.join(omission_lines) or '- 暂无遗漏统计',
            'today_summary': '\n'.join(today_lines) or '- 暂无今日统计',
            'preview_summary': '\n'.join(preview_lines[:10]) or '- 暂无聚合走势',
            'latest_draw_summary': draw_summary_lines[0] if draw_summary_lines else '- 暂无历史数据',
            'default_data_block': default_data_block
        }

    def _extract_draw_number_expression(self, draw: dict) -> str:
        payload_text = draw.get('source_payload') or ''
        if not payload_text:
            return ''

        try:
            payload = json.loads(payload_text)
            return str(payload.get('number') or '')
        except (TypeError, json.JSONDecodeError):
            return ''

    def _render_prompt_template(self, prompt: str, prompt_variables: dict) -> str:
        rendered_prompt = prompt or ''
        for key, value in prompt_variables.items():
            rendered_prompt = rendered_prompt.replace(f'{{{{{key}}}}}', str(value))
        return rendered_prompt

    def _contains_placeholder(self, prompt: str, prompt_variables: dict) -> bool:
        if not prompt:
            return False
        return any(f'{{{{{key}}}}}' in prompt for key in prompt_variables)

    def _build_default_data_block(
        self,
        injection_mode: str,
        draw_summary_lines: list[str],
        draw_csv_lines: list[str],
        omission_lines: list[str],
        today_lines: list[str],
        preview_lines: list[str],
        current_time_beijing: str,
        next_issue_no: str,
        countdown: str
    ) -> str:
        if injection_mode == 'raw':
            return f"""输入：
- 当前北京时间：{current_time_beijing}
- 下一期期号：{next_issue_no}
- 倒计时：{countdown}
- 最近开奖数据：
{chr(10).join(draw_csv_lines) if draw_csv_lines else '期号, 数字1, 数字2, 数字3, 和值'}

补充统计：
- 遗漏：
{chr(10).join(omission_lines) if omission_lines else '- 暂无遗漏统计'}
- 今日统计：
{chr(10).join(today_lines) if today_lines else '- 暂无今日统计'}"""

        return f"""输入：
- 当前北京时间：{current_time_beijing}
- 下一期期号：{next_issue_no}
- 倒计时：{countdown}
- 最近开奖摘要：
{chr(10).join(draw_summary_lines) if draw_summary_lines else '- 暂无历史数据'}
- 遗漏统计：
{chr(10).join(omission_lines) if omission_lines else '- 暂无遗漏统计'}
- 今日统计：
{chr(10).join(today_lines) if today_lines else '- 暂无今日统计'}
- 聚合走势：
{chr(10).join(preview_lines[:10]) if preview_lines else '- 暂无聚合走势'}"""

    def _injection_mode_label(self, injection_mode: str) -> str:
        if injection_mode == 'raw':
            return '原始模式'
        return '摘要模式'

    def _call_llm(self, prompt: str) -> str:
        return self._call_llm_with_metadata(prompt)['raw_response']

    def _call_llm_with_metadata(
        self,
        prompt: str,
        system_prompt: Optional[str] = None,
        max_output_tokens: int = 1200,
        json_output: bool = False,
        request_time_budget_seconds: Optional[float] = None
    ) -> dict:
        last_error: Optional[Exception] = None
        system_prompt = system_prompt or (
            "你是 PC28 预测助手。"
            "禁止输出思考过程、分析草稿、字段说明、Markdown 或代码块。"
            "你必须遵守字段契约，只输出单个 JSON 对象。"
        )
        resolved_api_mode = self._resolve_api_mode()
        request_started_at = time.monotonic()
        for _ in range(self.transport_attempts):
            transport_budget_seconds = self._remaining_request_time_budget(
                request_time_budget_seconds,
                request_started_at
            )
            if request_time_budget_seconds is not None and not self._has_viable_request_window(transport_budget_seconds):
                last_error = AIPredictionError('请求时间预算已耗尽，已停止继续尝试', category='deadline')
                break
            failed_transport_hosts: set[str] = set()
            attempted_any_candidate = False
            preferred_base_url = self._get_preferred_base_url(resolved_api_mode)

            for base_url in self._candidate_base_urls(resolved_api_mode):
                candidate_budget_seconds = self._remaining_request_time_budget(
                    request_time_budget_seconds,
                    request_started_at
                )
                if request_time_budget_seconds is not None and not self._has_viable_request_window(candidate_budget_seconds):
                    last_error = AIPredictionError('请求时间预算已耗尽，已停止继续尝试', category='deadline')
                    break
                host = self._base_url_host(base_url)
                if host and host in failed_transport_hosts:
                    continue

                attempted_any_candidate = True
                try:
                    if self._should_use_compatible_http_transport(base_url):
                        result = self._call_llm_via_compatible_http(
                            base_url=base_url,
                            resolved_api_mode=resolved_api_mode,
                            prompt=prompt,
                            system_prompt=system_prompt,
                            max_output_tokens=max_output_tokens,
                            json_output=json_output,
                            request_time_budget_seconds=candidate_budget_seconds
                        )
                    else:
                        result = self._call_llm_via_openai_sdk(
                            base_url=base_url,
                            resolved_api_mode=resolved_api_mode,
                            prompt=prompt,
                            system_prompt=system_prompt,
                            max_output_tokens=max_output_tokens,
                            json_output=json_output,
                            request_time_budget_seconds=candidate_budget_seconds
                        )
                    self._store_preferred_base_url(resolved_api_mode, base_url)
                    return result
                except (APIConnectionError, APIError, RequestException, Exception) as exc:
                    last_error = exc
                    if preferred_base_url and base_url == preferred_base_url:
                        self._clear_preferred_base_url(resolved_api_mode, base_url)
                    if (self._is_transport_exception(exc) or isinstance(exc, (APIConnectionError, RequestException))) and host:
                        failed_transport_hosts.add(host)
                    continue

            if not attempted_any_candidate or not self._is_transport_exception(last_error):
                break

        normalized_error = self._normalize_ai_exception(last_error)
        message = str(normalized_error)
        if isinstance(last_error, (APIConnectionError, RequestException)):
            message = f'API 连接失败：{last_error}'
        elif isinstance(last_error, APIError):
            message = f'API 调用失败（模式={resolved_api_mode}）：{last_error}'
        elif last_error is not None:
            message = f'LLM 调用失败（模式={resolved_api_mode}）：{last_error}'
        raise AIPredictionError(message, category=normalized_error.category)

    def _call_llm_via_openai_sdk(
        self,
        base_url: str,
        resolved_api_mode: str,
        prompt: str,
        system_prompt: str,
        max_output_tokens: int,
        json_output: bool,
        request_time_budget_seconds: Optional[float] = None
    ) -> dict:
        client = OpenAI(
            api_key=self.api_key,
            base_url=base_url,
            timeout=self._build_openai_timeout(request_time_budget_seconds),
            max_retries=0
        )
        capability_cache_key = self._build_gateway_capability_cache_key(base_url, resolved_api_mode)
        if resolved_api_mode == 'responses':
            response_kwargs = {
                'model': self.model_name,
                'instructions': system_prompt,
                'input': prompt,
                'temperature': self.temperature
            }
            if json_output:
                response_kwargs['text'] = {
                    'format': {
                        'type': 'json_object'
                    }
                }

            response, latency_ms = self._call_with_token_limit_fallback(
                capability_cache_key=capability_cache_key,
                base_request_kwargs=response_kwargs,
                resolved_api_mode=resolved_api_mode,
                max_output_tokens=max_output_tokens,
                prefer_legacy_chat_token_param=False,
                caller=lambda request_kwargs: client.responses.create(**request_kwargs)
            )
            raw_response = self._extract_response_output_text(response)
            return {
                'raw_response': raw_response,
                'api_mode': resolved_api_mode,
                'response_model': getattr(response, 'model', self.model_name),
                'finish_reason': self._extract_responses_finish_reason(response),
                'latency_ms': latency_ms
            }

        response_kwargs = {
            'model': self.model_name,
            'messages': [
                {'role': 'system', 'content': system_prompt},
                {'role': 'user', 'content': prompt}
            ],
            'temperature': self.temperature
        }
        response_kwargs.update(self._build_reasoning_request_options(resolved_api_mode))
        provider_extra_body = self._build_provider_extra_body(resolved_api_mode)
        if provider_extra_body:
            response_kwargs['extra_body'] = provider_extra_body
        if json_output:
            response_kwargs['response_format'] = {'type': 'json_object'}

        response, latency_ms = self._call_with_token_limit_fallback(
            capability_cache_key=capability_cache_key,
            base_request_kwargs=response_kwargs,
            resolved_api_mode=resolved_api_mode,
            max_output_tokens=max_output_tokens,
            prefer_legacy_chat_token_param=False,
            caller=lambda request_kwargs: client.chat.completions.create(**request_kwargs)
        )
        raw_response = self._extract_message_text(response)
        return {
            'raw_response': raw_response,
            'api_mode': resolved_api_mode,
            'response_model': getattr(response, 'model', self.model_name),
            'finish_reason': self._extract_chat_finish_reason(response),
            'latency_ms': latency_ms
        }

    def _call_llm_via_compatible_http(
        self,
        base_url: str,
        resolved_api_mode: str,
        prompt: str,
        system_prompt: str,
        max_output_tokens: int,
        json_output: bool,
        request_time_budget_seconds: Optional[float] = None
    ) -> dict:
        endpoint = self._build_compatible_endpoint(base_url, resolved_api_mode)
        capability_cache_key = self._build_gateway_capability_cache_key(base_url, resolved_api_mode)
        payload = self._build_compatible_payload(
            resolved_api_mode=resolved_api_mode,
            prompt=prompt,
            system_prompt=system_prompt,
            max_output_tokens=None,
            json_output=json_output
        )
        response, latency_ms = self._call_with_token_limit_fallback(
            capability_cache_key=capability_cache_key,
            base_request_kwargs=payload,
            resolved_api_mode=resolved_api_mode,
            max_output_tokens=max_output_tokens,
            prefer_legacy_chat_token_param=True,
            caller=lambda request_kwargs: requests.post(
                endpoint,
                headers=self._build_compatible_headers(),
                json=request_kwargs,
                timeout=self._build_requests_timeout(request_time_budget_seconds)
            )
        )
        if response.status_code >= 400:
            raise Exception(
                f'HTTP {response.status_code}：{self._extract_http_error_message(response)}'
            )

        payload = self._parse_compatible_http_response(
            response=response,
            resolved_api_mode=resolved_api_mode
        )

        if resolved_api_mode == 'responses':
            raw_response = self._extract_response_output_text(payload)
            finish_reason = self._extract_responses_finish_reason(payload)
        else:
            raw_response = self._extract_message_text(payload)
            finish_reason = self._extract_chat_finish_reason(payload)

        return {
            'raw_response': raw_response,
            'api_mode': resolved_api_mode,
            'response_model': payload.get('model', self.model_name),
            'finish_reason': finish_reason,
            'latency_ms': latency_ms
        }

    def _build_compatible_endpoint(self, base_url: str, resolved_api_mode: str) -> str:
        suffix = 'responses' if resolved_api_mode == 'responses' else 'chat/completions'
        return f"{base_url.rstrip('/')}/{suffix}"

    def _build_compatible_payload(
        self,
        resolved_api_mode: str,
        prompt: str,
        system_prompt: str,
        max_output_tokens: Optional[int],
        json_output: bool
    ) -> dict:
        if resolved_api_mode == 'responses':
            payload = {
                'model': self.model_name,
                'instructions': system_prompt,
                'input': prompt,
                'temperature': self.temperature,
                'stream': False
            }
            if max_output_tokens is not None:
                payload['max_output_tokens'] = max_output_tokens
            if json_output:
                payload['text'] = {
                    'format': {
                        'type': 'json_object'
                    }
                }
            return payload

        payload = {
            'model': self.model_name,
            'messages': [
                {'role': 'system', 'content': system_prompt},
                {'role': 'user', 'content': prompt}
            ],
            'temperature': self.temperature,
            'stream': False
        }
        payload.update(self._build_reasoning_request_options(resolved_api_mode))
        if json_output:
            payload['response_format'] = {'type': 'json_object'}
        payload.update(self._build_provider_extra_body(resolved_api_mode))
        return payload

    def _call_with_token_limit_fallback(
        self,
        capability_cache_key: tuple[str, str, str],
        base_request_kwargs: dict,
        resolved_api_mode: str,
        max_output_tokens: int,
        prefer_legacy_chat_token_param: bool,
        caller
    ) -> tuple[object, int]:
        last_error: Optional[Exception] = None
        disabled_parameters = self._get_cached_disabled_parameters(capability_cache_key)
        attempted_request_keys: set[str] = set()

        while True:
            attempted_in_round = False
            should_restart_round = False
            for token_limit_kwargs in self._iter_token_limit_kwargs(
                resolved_api_mode=resolved_api_mode,
                max_output_tokens=max_output_tokens,
                prefer_legacy_chat_token_param=prefer_legacy_chat_token_param
            ):
                if any(parameter in disabled_parameters for parameter in token_limit_kwargs):
                    continue
                request_kwargs = self._build_fallback_request_kwargs(
                    base_request_kwargs=base_request_kwargs,
                    token_limit_kwargs=token_limit_kwargs,
                    disabled_parameters=disabled_parameters
                )
                self._validate_non_thinking_request_options(
                    request_kwargs,
                    require_token_limit=max_output_tokens > 0
                )
                request_key = json.dumps(request_kwargs, ensure_ascii=False, sort_keys=True)
                if request_key in attempted_request_keys:
                    continue

                attempted_request_keys.add(request_key)
                attempted_in_round = True
                start_time = time.perf_counter()
                try:
                    response = caller(request_kwargs)
                    unsupported_parameter = self._extract_unsupported_parameter_from_response(response)
                    if unsupported_parameter:
                        last_error = Exception(
                            f'HTTP {response.status_code}：{self._extract_http_error_message(response)}'
                        )
                        if unsupported_parameter not in disabled_parameters:
                            disabled_parameters.add(unsupported_parameter)
                            self._store_cached_disabled_parameters(capability_cache_key, disabled_parameters)
                            should_restart_round = True
                            break
                        continue
                    self._store_cached_disabled_parameters(capability_cache_key, disabled_parameters)
                    return response, int((time.perf_counter() - start_time) * 1000)
                except Exception as exc:
                    unsupported_parameter = self._extract_unsupported_parameter_name(str(exc))
                    if not unsupported_parameter:
                        raise
                    last_error = exc
                    if unsupported_parameter not in disabled_parameters:
                        disabled_parameters.add(unsupported_parameter)
                        self._store_cached_disabled_parameters(capability_cache_key, disabled_parameters)
                        should_restart_round = True
                        break
                    continue

            if should_restart_round:
                continue
            if not attempted_in_round:
                break

        self._store_cached_disabled_parameters(capability_cache_key, disabled_parameters)
        if last_error is not None:
            raise last_error
        raise RuntimeError('未生成可用的 token 限制参数')

    def _validate_non_thinking_request_options(
        self,
        request_kwargs: dict,
        require_token_limit: bool
    ) -> None:
        if not self._is_explicit_non_thinking_mode():
            return

        extra_body = request_kwargs.get('extra_body')
        extra_body = extra_body if isinstance(extra_body, dict) else {}
        thinking = request_kwargs.get('thinking') or extra_body.get('thinking')
        thinking_disabled = isinstance(thinking, dict) and thinking.get('type') == 'disabled'
        reasoning_effort_disabled = str(request_kwargs.get('reasoning_effort') or '').lower() == 'none'
        if not thinking_disabled and not reasoning_effort_disabled:
            raise ValueError(
                '当前 AI 网关不支持关闭思考参数；已停止请求，避免静默退回推理模式。'
            )

        if require_token_limit and not any(
            request_kwargs.get(parameter) is not None
            for parameter in ('max_tokens', 'max_completion_tokens', 'max_output_tokens')
        ):
            raise ValueError(
                '当前 AI 网关不支持输出长度限制；已停止请求，避免生成过长内容。'
            )

    def _build_gateway_capability_cache_key(self, base_url: str, resolved_api_mode: str) -> tuple[str, str, str]:
        return (
            base_url.rstrip('/'),
            str(self.model_name or '').strip(),
            resolved_api_mode
        )

    def _build_preferred_base_url_cache_key(self, resolved_api_mode: str) -> tuple[str, str, str]:
        return (
            self.api_url.rstrip('/'),
            str(self.model_name or '').strip(),
            resolved_api_mode
        )

    def _get_cached_disabled_parameters(self, capability_cache_key: tuple[str, str, str]) -> set[str]:
        now = time.time()
        with self._gateway_capability_cache_lock:
            entry = self._gateway_capability_cache.get(capability_cache_key)
            if not entry:
                return set()

            expires_at = float(entry.get('expires_at') or 0)
            if expires_at and expires_at <= now:
                self._gateway_capability_cache.pop(capability_cache_key, None)
                return set()

            disabled_parameters = entry.get('disabled_parameters') or []
            return {
                str(parameter).strip()
                for parameter in disabled_parameters
                if str(parameter).strip()
            }

    def _store_cached_disabled_parameters(
        self,
        capability_cache_key: tuple[str, str, str],
        disabled_parameters: set[str]
    ) -> None:
        with self._gateway_capability_cache_lock:
            if not disabled_parameters:
                self._gateway_capability_cache.pop(capability_cache_key, None)
                return

            self._gateway_capability_cache[capability_cache_key] = {
                'disabled_parameters': sorted(disabled_parameters),
                'expires_at': time.time() + self._gateway_capability_cache_ttl_seconds
            }

    def _build_fallback_request_kwargs(
        self,
        base_request_kwargs: dict,
        token_limit_kwargs: dict,
        disabled_parameters: set[str]
    ) -> dict:
        request_kwargs = {
            **base_request_kwargs,
            **token_limit_kwargs
        }
        for parameter in disabled_parameters:
            request_kwargs.pop(parameter, None)

        extra_body = request_kwargs.get('extra_body')
        if isinstance(extra_body, dict):
            normalized_extra_body = {
                key: value
                for key, value in extra_body.items()
                if key not in disabled_parameters
            }
            if normalized_extra_body:
                request_kwargs['extra_body'] = normalized_extra_body
            else:
                request_kwargs.pop('extra_body', None)
        return request_kwargs

    def _get_preferred_base_url(self, resolved_api_mode: str) -> str | None:
        cache_key = self._build_preferred_base_url_cache_key(resolved_api_mode)
        now = time.time()
        with self._preferred_base_url_cache_lock:
            entry = self._preferred_base_url_cache.get(cache_key)
            if not entry:
                return None

            expires_at = float(entry.get('expires_at') or 0)
            if expires_at and expires_at <= now:
                self._preferred_base_url_cache.pop(cache_key, None)
                return None

            base_url = str(entry.get('base_url') or '').strip()
            return base_url or None

    def _store_preferred_base_url(self, resolved_api_mode: str, base_url: str) -> None:
        cache_key = self._build_preferred_base_url_cache_key(resolved_api_mode)
        with self._preferred_base_url_cache_lock:
            self._preferred_base_url_cache[cache_key] = {
                'base_url': base_url.rstrip('/'),
                'expires_at': time.time() + self._preferred_base_url_cache_ttl_seconds
            }

    def _clear_preferred_base_url(self, resolved_api_mode: str, base_url: str | None = None) -> None:
        cache_key = self._build_preferred_base_url_cache_key(resolved_api_mode)
        with self._preferred_base_url_cache_lock:
            if base_url is None:
                self._preferred_base_url_cache.pop(cache_key, None)
                return

            cached_base_url = self._preferred_base_url_cache.get(cache_key, {}).get('base_url')
            if str(cached_base_url or '').rstrip('/') == base_url.rstrip('/'):
                self._preferred_base_url_cache.pop(cache_key, None)

    def _base_url_host(self, base_url: str) -> str:
        return (urlparse(base_url).hostname or '').strip().lower()

    def _is_transport_exception(self, exc: Exception | None) -> bool:
        return self._normalize_ai_exception(exc).category == 'transport'

    def _resolve_prediction_request_budget_seconds(self, context: dict) -> float | None:
        countdown_seconds = self._parse_countdown_seconds(context.get('countdown'))
        if countdown_seconds is None:
            return None

        request_budget_seconds = float(countdown_seconds - self.prediction_cutoff_buffer_seconds)
        self._ensure_viable_prediction_request_window(
            countdown=context.get('countdown'),
            request_time_budget_seconds=request_budget_seconds
        )
        return request_budget_seconds

    def _ensure_viable_prediction_request_window(
        self,
        countdown,
        request_time_budget_seconds: Optional[float]
    ) -> None:
        if self._has_viable_request_window(request_time_budget_seconds):
            return

        countdown_text = str(countdown or '--:--:--')
        raise AIPredictionError(
            (
                f'距离封盘仅剩 {countdown_text}，扣除安全缓冲 '
                f'{self.prediction_cutoff_buffer_seconds} 秒后可用请求窗口不足 '
                f'{self.prediction_min_request_window_seconds} 秒，已跳过 AI 调用'
            ),
            category='deadline'
        )

    def _has_viable_request_window(self, request_time_budget_seconds: Optional[float]) -> bool:
        if request_time_budget_seconds is None:
            return True
        return float(request_time_budget_seconds) >= float(self.prediction_min_request_window_seconds)

    def _remaining_request_time_budget(
        self,
        request_time_budget_seconds: Optional[float],
        started_at: float
    ) -> Optional[float]:
        if request_time_budget_seconds is None:
            return None

        elapsed_seconds = max(0.0, time.monotonic() - started_at)
        return max(0.0, float(request_time_budget_seconds) - elapsed_seconds)

    def _parse_countdown_seconds(self, countdown) -> int | None:
        text = str(countdown or '').strip()
        if not text or text == '--:--:--':
            return None

        parts = text.split(':')
        if len(parts) not in {2, 3}:
            return None
        if any(not part.isdigit() for part in parts):
            return None

        values = [int(part) for part in parts]
        if len(values) == 2:
            minutes, seconds = values
            return minutes * 60 + seconds

        hours, minutes, seconds = values
        return hours * 3600 + minutes * 60 + seconds

    def _resolve_request_timeout_budget(
        self,
        request_time_budget_seconds: Optional[float]
    ) -> tuple[float, float]:
        if request_time_budget_seconds is None:
            return self.connect_timeout_seconds, self.read_timeout_seconds

        total_budget_seconds = max(1.0, float(request_time_budget_seconds))
        connect_timeout_seconds = min(
            self.connect_timeout_seconds,
            max(1.0, min(5.0, total_budget_seconds * 0.25))
        )
        read_timeout_seconds = min(
            self.read_timeout_seconds,
            max(1.0, total_budget_seconds - connect_timeout_seconds)
        )
        return connect_timeout_seconds, read_timeout_seconds

    def _build_openai_timeout(self, request_time_budget_seconds: Optional[float] = None) -> httpx.Timeout:
        connect_timeout_seconds, read_timeout_seconds = self._resolve_request_timeout_budget(
            request_time_budget_seconds
        )
        return httpx.Timeout(
            connect=connect_timeout_seconds,
            read=read_timeout_seconds,
            write=connect_timeout_seconds,
            pool=connect_timeout_seconds
        )

    def _build_requests_timeout(self, request_time_budget_seconds: Optional[float] = None) -> tuple[float, float]:
        return self._resolve_request_timeout_budget(request_time_budget_seconds)

    def _iter_token_limit_kwargs(
        self,
        resolved_api_mode: str,
        max_output_tokens: int,
        prefer_legacy_chat_token_param: bool
    ) -> list[dict]:
        if max_output_tokens <= 0:
            return [{}]

        if resolved_api_mode == 'responses':
            return [
                {'max_output_tokens': max_output_tokens},
                {}
            ]

        primary_key = 'max_tokens' if prefer_legacy_chat_token_param else 'max_completion_tokens'
        secondary_key = 'max_completion_tokens' if prefer_legacy_chat_token_param else 'max_tokens'
        return [
            {primary_key: max_output_tokens},
            {secondary_key: max_output_tokens},
            {}
        ]

    def _extract_unsupported_parameter_name(self, message: str) -> Optional[str]:
        message = str(message or '').lower()
        if not message:
            return None

        has_unsupported_parameter_error = any(keyword in message for keyword in [
            'unsupported parameter',
            'unknown parameter',
            'unknown field',
            'unexpected field',
            'unexpected keyword',
            'unrecognized request argument',
            'unrecognized parameter',
            'invalid parameter',
            'requires a json schema',
            'use response_format with type json_schema',
            'use guided_json',
            'extra inputs are not permitted',
            'not allowed',
            'not permitted'
        ])
        has_invalid_reasoning_effort_value = (
            'reasoning_effort' in message
            and any(keyword in message for keyword in [
                'invalid value',
                'supported values',
                'must be one of'
            ])
        )
        if not has_unsupported_parameter_error and not has_invalid_reasoning_effort_value:
            return None

        supported_candidates = [
            'max_output_tokens',
            'max_completion_tokens',
            'max_tokens',
            'temperature',
            'response_format',
            'reasoning_effort',
            'reasoning_split',
            'thinking',
            'enable_thinking',
            'text.format',
            'text'
        ]
        for parameter in supported_candidates:
            if parameter in message:
                return parameter.split('.')[0]
        return None

    def _build_provider_extra_body(self, resolved_api_mode: str) -> dict:
        if resolved_api_mode != 'chat_completions':
            return {}
        if self._is_explicit_non_thinking_mode():
            return {'thinking': {'type': 'disabled'}}
        return {}

    def _build_reasoning_request_options(self, resolved_api_mode: str) -> dict:
        if resolved_api_mode == 'chat_completions' and self._is_explicit_non_thinking_mode():
            # Some gateways validate thinking.type against reasoning_effort and
            # reject a disabled switch unless effort is explicitly set to none.
            return {'reasoning_effort': 'none'}
        return {}

    def _is_explicit_non_thinking_mode(self) -> bool:
        return self.api_mode == 'chat_completions_no_thinking'

    def _is_minimax_reasoning_model(self) -> bool:
        model_name = str(self.model_name or '').strip().lower()
        return model_name.startswith('minimax-m2')

    def _is_glm_reasoning_model(self) -> bool:
        model_name = self._normalized_model_id()
        return model_name.startswith(('glm-4.', 'glm-5'))

    def _is_deepseek_reasoning_model(self) -> bool:
        model_name = self._normalized_model_id()
        return model_name.startswith((
            'deepseek-r1',
            'deepseek-reasoner',
            'deepseek-v3.1',
            'deepseek-v3.2',
            'deepseek-v4'
        ))

    def _is_deepseek_toggleable_model(self) -> bool:
        model_name = self._normalized_model_id()
        return model_name.startswith(('deepseek-v3.1', 'deepseek-v3.2', 'deepseek-v4'))

    def _normalized_model_id(self) -> str:
        model_name = str(self.model_name or '').strip().lower()
        return model_name.rsplit('/', 1)[-1]

    def _is_slow_reasoning_model(self) -> bool:
        model_name = str(self.model_name or '').strip().lower()
        return (
            self._is_minimax_reasoning_model()
            or self._is_glm_reasoning_model()
            or self._is_deepseek_reasoning_model()
            or 'thinking' in model_name
            or 'reasoning' in model_name
            or model_name.startswith(('o1', 'o3', 'o4'))
        )

    def _extract_unsupported_parameter_from_response(self, response) -> Optional[str]:
        status_code = getattr(response, 'status_code', 200)
        if not isinstance(status_code, int) or status_code < 400:
            return None

        try:
            message = self._extract_http_error_message(response)
        except Exception:
            return None

        return self._extract_unsupported_parameter_name(message)

    def _build_compatible_headers(self) -> dict:
        return {
            'Authorization': f'Bearer {self.api_key}',
            'Content-Type': 'application/json',
            'Accept': 'application/json',
            'User-Agent': 'AITradingSimulator/1.0'
        }

    def _decode_compatible_response_body(self, response: requests.Response) -> str:
        raw_bytes = response.content or b''
        if not raw_bytes:
            return response.text or ''

        candidate_encodings = []
        for encoding in ('utf-8', getattr(response, 'encoding', None), getattr(response, 'apparent_encoding', None)):
            normalized = str(encoding or '').strip()
            if normalized and normalized not in candidate_encodings:
                candidate_encodings.append(normalized)

        for encoding in candidate_encodings:
            try:
                return raw_bytes.decode(encoding)
            except (LookupError, UnicodeDecodeError):
                continue

        return raw_bytes.decode('utf-8', errors='replace')

    def _extract_http_error_message(self, response: requests.Response) -> str:
        body = self._decode_compatible_response_body(response).strip()
        if not body:
            return response.reason or '未知错误'

        try:
            payload = json.loads(body)
        except ValueError:
            return body[:500]

        if isinstance(payload, dict):
            error_payload = payload.get('error')
            if isinstance(error_payload, dict):
                message = error_payload.get('message') or error_payload.get('code')
                if message:
                    return str(message)
            if error_payload:
                return str(error_payload)
            message = payload.get('message')
            if message:
                return str(message)
        return body[:500]

    def _parse_compatible_http_response(
        self,
        response: requests.Response,
        resolved_api_mode: str
    ) -> dict:
        body = self._decode_compatible_response_body(response)
        parse_error = None
        try:
            parsed_payload = json.loads(body)
        except ValueError as exc:
            parsed_payload = None
            parse_error = exc

        if isinstance(parsed_payload, dict):
            return parsed_payload

        content_type = response.headers.get('Content-Type', '')
        if self._looks_like_sse_response(body, content_type):
            return self._parse_sse_payload(
                raw_body=body,
                resolved_api_mode=resolved_api_mode
            )

        if parsed_payload is None:
            raise ValueError(f'API 返回了非 JSON 内容：{body[:500]}') from parse_error
        if not isinstance(parsed_payload, dict):
            raise ValueError(f'API 返回的 JSON 不是对象：{body[:500]}')
        return parsed_payload

    def _looks_like_sse_response(self, body: str, content_type: str) -> bool:
        lowered_content_type = (content_type or '').lower()
        if 'text/event-stream' in lowered_content_type:
            return True

        stripped = (body or '').lstrip()
        return stripped.startswith('data:') or '\ndata:' in stripped

    def _parse_sse_payload(self, raw_body: str, resolved_api_mode: str) -> dict:
        event_payloads = self._extract_sse_event_payloads(raw_body)
        if not event_payloads:
            raise ValueError(f'API 返回了 SSE 流，但没有有效 JSON 事件：{raw_body[:500]}')

        if resolved_api_mode == 'responses':
            return self._build_responses_payload_from_sse(event_payloads, raw_body)
        return self._build_chat_payload_from_sse(event_payloads, raw_body)

    def _extract_sse_event_payloads(self, raw_body: str) -> list[dict]:
        payloads = []
        current_data_lines: list[str] = []

        def flush_current_event() -> None:
            if not current_data_lines:
                return

            data_block = '\n'.join(current_data_lines).strip()
            current_data_lines.clear()
            if not data_block or data_block == '[DONE]':
                return

            try:
                payload = json.loads(data_block)
            except json.JSONDecodeError:
                return

            if isinstance(payload, dict):
                payloads.append(payload)

        for raw_line in (raw_body or '').splitlines():
            line = raw_line.rstrip('\r')
            if not line.strip():
                flush_current_event()
                continue
            if line.startswith(':'):
                continue
            if line.startswith('data:'):
                current_data_lines.append(line[5:].lstrip())

        flush_current_event()
        return payloads

    def _build_chat_payload_from_sse(self, event_payloads: list[dict], raw_body: str) -> dict:
        response_id = None
        model = self.model_name
        created = None
        role = 'assistant'
        finish_reason = 'unknown'
        usage = None
        content_parts: list[str] = []
        reasoning_parts: list[str] = []

        for event_payload in event_payloads:
            response_id = event_payload.get('id') or response_id
            model = event_payload.get('model') or model
            created = event_payload.get('created') or created
            if event_payload.get('usage') is not None:
                usage = event_payload.get('usage')

            choices = event_payload.get('choices') or []
            for choice in choices:
                if not isinstance(choice, dict):
                    continue

                finish_reason = choice.get('finish_reason') or finish_reason
                delta = choice.get('delta') or {}
                if not isinstance(delta, dict):
                    continue

                role = delta.get('role') or role

                content_text = self._collect_stream_text(delta.get('content'))
                if content_text:
                    content_parts.append(content_text)

                reasoning_text = self._collect_stream_text(
                    delta.get('reasoning_content')
                    or delta.get('reasoning')
                    or delta.get('output_text')
                    or delta.get('text')
                )
                if reasoning_text:
                    reasoning_parts.append(reasoning_text)

        content = ''.join(content_parts)
        reasoning_content = ''.join(reasoning_parts)
        if not content and not reasoning_content:
            raise ValueError(f'API 返回了 SSE 流，但没有可用内容：{raw_body[:500]}')

        message = {
            'role': role or 'assistant',
            'content': content
        }
        if reasoning_content:
            message['reasoning_content'] = reasoning_content

        return {
            'id': response_id,
            'object': 'chat.completion',
            'created': created,
            'model': model,
            'choices': [
                {
                    'index': 0,
                    'message': message,
                    'finish_reason': finish_reason
                }
            ],
            'usage': usage
        }

    def _build_responses_payload_from_sse(self, event_payloads: list[dict], raw_body: str) -> dict:
        response_id = None
        model = self.model_name
        status = 'unknown'
        output_text_parts: list[str] = []

        for event_payload in event_payloads:
            response_id = event_payload.get('id') or response_id
            model = event_payload.get('model') or model
            status = event_payload.get('status') or status

            response_payload = event_payload.get('response')
            if isinstance(response_payload, dict):
                response_id = response_payload.get('id') or response_id
                model = response_payload.get('model') or model
                status = response_payload.get('status') or status
                if event_payload.get('type') == 'response.completed':
                    return response_payload

            if event_payload.get('type') == 'response.output_text.delta':
                delta = event_payload.get('delta')
                if isinstance(delta, str):
                    output_text_parts.append(delta)
                continue

            output_text = self._collect_stream_text(event_payload.get('output_text'))
            if output_text:
                output_text_parts.append(output_text)

        output_text = ''.join(output_text_parts)
        if not output_text:
            raise ValueError(f'API 返回了 SSE 流，但没有可用内容：{raw_body[:500]}')

        return {
            'id': response_id,
            'model': model,
            'status': status,
            'output_text': output_text
        }

    def _should_use_compatible_http_transport(self, base_url: str) -> bool:
        host = (urlparse(base_url).hostname or '').lower()
        return not self._is_official_openai_host(host)

    def _is_official_openai_host(self, host: str) -> bool:
        return host in {'api.openai.com', 'openai.com'} or host.endswith('.openai.com')

    def _extract_json_payload(self, raw_response: str):
        text = self._prepare_response_text(raw_response)
        if not text:
            raise ValueError('AI 返回为空')

        payload = self._load_json_candidate(text)
        if payload is not None:
            return payload

        json_match = re.search(r'(\{.*\}|\[.*\])', text, re.DOTALL)
        if json_match:
            payload = self._load_json_candidate(json_match.group(0))
            if payload is not None:
                return payload

        raise ValueError(f'无法从模型响应中解析 JSON：{text[:300]}')

    def _extract_json_object(self, raw_response: str) -> dict:
        payload = self._extract_json_payload(raw_response)
        if not isinstance(payload, dict):
            raise ValueError('AI 返回的 JSON 不是对象')
        return payload

    def _resolve_api_mode(self) -> str:
        if self.api_mode == 'chat_completions_no_thinking':
            return 'chat_completions'
        if self.api_mode != 'auto':
            return self.api_mode

        host = urlparse(self.api_url).hostname or ''
        host = host.lower()
        if self._is_official_openai_host(host):
            return 'responses'
        return 'chat_completions'

    def _normalize_ai_exception(self, exc: Exception | None, default_category: str = 'ai_error') -> AIPredictionError:
        if isinstance(exc, AIPredictionError):
            return exc

        message = str(exc or '未知 AI 错误')
        lowered_message = message.lower()
        category = default_category

        if any(keyword in lowered_message for keyword in ['quota', 'insufficient_quota', 'billing', '余额', '额度']):
            category = 'quota'
        elif any(keyword in lowered_message for keyword in [
            'invalid api key',
            'incorrect api key',
            'unauthorized',
            'authentication',
            '401',
            'key失效',
            '鉴权',
            'no active api keys',
            'no available channel',
            'model does not exist',
            'do not have access'
        ]):
            category = 'auth'
        elif any(keyword in lowered_message for keyword in ['rate limit', '429', 'too many requests']):
            category = 'rate_limit'
        elif any(keyword in lowered_message for keyword in ['容量超过限制', 'capacity', 'over capacity', 'available capacity']):
            category = 'rate_limit'
        elif any(keyword in lowered_message for keyword in ['无法解析', 'json', '格式', 'schema', 'parse', '字段缺失']):
            category = 'parse'
        elif any(keyword in lowered_message for keyword in ['timed out', 'timeout', 'read timeout']):
            category = 'deadline'
        elif any(keyword in lowered_message for keyword in ['连接', 'connect', 'connection', 'network', 'dns']):
            category = 'transport'

        return AIPredictionError(message, category=category)

    def _attach_prediction_debug_context(
        self,
        error: Exception,
        raw_response: str,
        prompt_snapshot: str,
        finish_reason: Optional[str]
    ) -> Exception:
        setattr(error, 'raw_response', raw_response or getattr(error, 'raw_response', ''))
        setattr(error, 'prompt_snapshot', prompt_snapshot or getattr(error, 'prompt_snapshot', ''))
        setattr(error, 'finish_reason', str(finish_reason or getattr(error, 'finish_reason', 'unknown')))
        return error

    def _extract_response_output_text(self, response) -> str:
        output_text = response.get('output_text') if isinstance(response, dict) else getattr(response, 'output_text', None)
        text = self._collect_text_fragments(output_text)
        if text:
            return text

        output_items = response.get('output') if isinstance(response, dict) else getattr(response, 'output', None)
        output_items = output_items or []
        parts = []
        for item in output_items:
            content_items = item.get('content') if isinstance(item, dict) else getattr(item, 'content', None)
            content_items = content_items or []
            for content_item in content_items:
                if isinstance(content_item, dict):
                    content_value = content_item.get('text') or content_item.get('content') or content_item
                else:
                    content_value = (
                        getattr(content_item, 'text', None)
                        or getattr(content_item, 'content', None)
                        or content_item
                    )
                candidate_text = self._collect_text_fragments(
                    content_value
                )
                if candidate_text:
                    parts.append(candidate_text)

        combined_text = '\n'.join(part for part in parts if part).strip()
        if combined_text:
            return combined_text

        response_dump = self._safe_model_dump(response)
        raise ValueError(f'Responses API 返回为空，原始响应片段：{response_dump[:500]}')

    def _extract_responses_finish_reason(self, response) -> str:
        status = response.get('status') if isinstance(response, dict) else getattr(response, 'status', None)
        incomplete_details = response.get('incomplete_details') if isinstance(response, dict) else getattr(response, 'incomplete_details', None)
        if incomplete_details is not None:
            reason = incomplete_details.get('reason') if isinstance(incomplete_details, dict) else getattr(incomplete_details, 'reason', None)
            if reason:
                return str(reason)
        if status:
            return str(status)
        return 'unknown'

    def _extract_message_text(self, response) -> str:
        choices = response.get('choices') if isinstance(response, dict) else getattr(response, 'choices', None)
        choices = choices or []
        if not choices:
            raise ValueError('AI 返回中没有 choices')

        choice = choices[0]
        message = choice.get('message') if isinstance(choice, dict) else getattr(choice, 'message', None)
        if message is None:
            raise ValueError('AI 返回中没有 message')

        content = message.get('content') if isinstance(message, dict) else getattr(message, 'content', None)
        text = self._collect_text_fragments(content)
        if text:
            return text

        fallback_fields = [
            'reasoning_content',
            'reasoning',
            'output_text',
            'text'
        ]
        for field_name in fallback_fields:
            value = message.get(field_name) if isinstance(message, dict) else getattr(message, field_name, None)
            text = self._collect_text_fragments(value)
            if text:
                return text

        tool_calls = message.get('tool_calls') if isinstance(message, dict) else getattr(message, 'tool_calls', None)
        tool_calls = tool_calls or []
        if tool_calls:
            tool_text_parts = []
            for tool_call in tool_calls:
                function_payload = tool_call.get('function') if isinstance(tool_call, dict) else getattr(tool_call, 'function', None)
                if function_payload is None:
                    continue
                arguments = function_payload.get('arguments') if isinstance(function_payload, dict) else getattr(function_payload, 'arguments', None)
                if arguments:
                    tool_text_parts.append(str(arguments).strip())
            tool_text = '\n'.join(part for part in tool_text_parts if part)
            if tool_text:
                return tool_text

        finish_reason = choice.get('finish_reason', 'unknown') if isinstance(choice, dict) else getattr(choice, 'finish_reason', 'unknown')
        usage = response.get('usage') if isinstance(response, dict) else getattr(response, 'usage', None)
        reasoning_tokens = self._extract_reasoning_tokens(usage)
        response_dump = self._safe_model_dump(response)

        if finish_reason == 'length' and reasoning_tokens:
            raise ValueError(
                f'AI 返回了纯推理结果，没有正文输出；finish_reason={finish_reason}，'
                f'reasoning_tokens={reasoning_tokens}。这通常是当前网关下的推理模型兼容性问题，'
                f'建议改用非推理聊天模型，或更换支持该模型完整输出的供应商。'
            )

        raise ValueError(
            f'AI 返回空 content，finish_reason={finish_reason}，'
            f'可用原始响应片段：{response_dump[:500]}'
        )

    def _extract_chat_finish_reason(self, response) -> str:
        choices = response.get('choices') if isinstance(response, dict) else getattr(response, 'choices', None)
        choices = choices or []
        if not choices:
            return 'unknown'

        choice = choices[0]
        if isinstance(choice, dict):
            return str(choice.get('finish_reason') or 'unknown')
        return getattr(choice, 'finish_reason', None) or 'unknown'

    def _collect_text_fragments(self, value) -> str:
        if value is None:
            return ''

        if isinstance(value, str):
            return value.strip()

        if isinstance(value, list):
            parts = []
            for item in value:
                if isinstance(item, str):
                    parts.append(item.strip())
                    continue
                if isinstance(item, dict):
                    parts.append(str(item.get('text') or item.get('content') or '').strip())
                    continue
                text_attr = getattr(item, 'text', None)
                if text_attr:
                    parts.append(str(text_attr).strip())
                    continue
                if hasattr(item, 'model_dump'):
                    dumped = item.model_dump()
                    parts.append(str(dumped.get('text') or dumped.get('content') or '').strip())
                    continue
                parts.append(str(item).strip())

            return '\n'.join(part for part in parts if part).strip()

        if hasattr(value, 'model_dump'):
            dumped = value.model_dump()
            return self._collect_text_fragments(dumped.get('text') or dumped.get('content'))

        return str(value).strip()

    def _collect_stream_text(self, value) -> str:
        if value is None:
            return ''

        if isinstance(value, str):
            return value

        if isinstance(value, list):
            return ''.join(self._collect_stream_text(item) for item in value)

        if isinstance(value, dict):
            if 'text' in value:
                return self._collect_stream_text(value.get('text'))
            if 'content' in value:
                return self._collect_stream_text(value.get('content'))
            if 'delta' in value:
                return self._collect_stream_text(value.get('delta'))
            return ''

        if hasattr(value, 'model_dump'):
            return self._collect_stream_text(value.model_dump())

        return str(value)

    def _safe_model_dump(self, value) -> str:
        if hasattr(value, 'model_dump_json'):
            try:
                return value.model_dump_json()
            except Exception:
                pass

        if hasattr(value, 'model_dump'):
            try:
                return json.dumps(value.model_dump(), ensure_ascii=False)
            except Exception:
                pass

        try:
            return json.dumps(value, ensure_ascii=False)
        except Exception:
            return str(value)

    def _extract_reasoning_tokens(self, usage) -> int:
        if usage is None:
            return 0

        completion_details = usage.get('completion_tokens_details') if isinstance(usage, dict) else getattr(usage, 'completion_tokens_details', None)
        if completion_details is None:
            return 0

        reasoning_tokens = completion_details.get('reasoning_tokens', 0) if isinstance(completion_details, dict) else getattr(completion_details, 'reasoning_tokens', 0)
        try:
            return int(reasoning_tokens or 0)
        except (TypeError, ValueError):
            return 0

    def _candidate_base_urls(self, resolved_api_mode: Optional[str] = None) -> list[str]:
        base_url = self.api_url.rstrip('/')
        candidates = [base_url]

        has_version_segment = '/v1' in base_url or '/openai' in base_url
        if not has_version_segment:
            candidates.append(f'{base_url}/v1')

        deduped = []
        for candidate in candidates:
            if candidate not in deduped:
                deduped.append(candidate)

        if resolved_api_mode:
            preferred_base_url = self._get_preferred_base_url(resolved_api_mode)
            if preferred_base_url and preferred_base_url in deduped:
                deduped.remove(preferred_base_url)
                deduped.insert(0, preferred_base_url)
        return deduped

    def _parse_response(self, raw_response: str, expected_issue_no: Optional[str], requested_targets) -> dict:
        text = self._prepare_response_text(raw_response)
        if not text:
            raise ValueError('AI 返回为空')

        payload = self._load_json_candidate(text)
        if payload is not None:
            return self._normalize_prediction(payload, expected_issue_no, requested_targets)

        json_match = re.search(r'\{.*\}', text, re.DOTALL)
        if json_match:
            payload = self._load_json_candidate(json_match.group(0))
            if payload is not None:
                return self._normalize_prediction(payload, expected_issue_no, requested_targets)

        prediction = self._extract_from_text(text, expected_issue_no, requested_targets)
        if not self._has_effective_prediction(prediction, requested_targets):
            raise ValueError('AI 返回未包含可用预测字段，请只输出最终 JSON 结果')
        return prediction

    def _prepare_response_text(self, raw_response: str) -> str:
        text = (raw_response or '').strip()
        if not text:
            return ''

        if '<think>' in text and '</think>' in text:
            text = text.split('</think>')[-1].strip()

        code_block_match = re.search(r'```(?:json)?\s*(\{.*\}|\[.*\])\s*```', text, re.DOTALL)
        if code_block_match:
            return code_block_match.group(1).strip()

        return text

    def _load_json_candidate(self, text: str):
        candidate_queue = [str(text or '').strip()]
        visited: set[str] = set()

        while candidate_queue:
            candidate = candidate_queue.pop(0).strip()
            if not candidate or candidate in visited:
                continue
            visited.add(candidate)

            try:
                payload = json.loads(candidate)
            except json.JSONDecodeError:
                payload = None

            if isinstance(payload, str):
                candidate_queue.append(payload.strip())
                continue
            if payload is not None:
                return payload

            if len(candidate) >= 2 and candidate[0] == candidate[-1] and candidate[0] in {'"', "'"}:
                candidate_queue.append(candidate[1:-1].strip())

            if '\\"' in candidate or '\\n' in candidate or '\\t' in candidate or '\\r' in candidate:
                candidate_queue.append(
                    candidate
                    .replace('\\"', '"')
                    .replace('\\n', '\n')
                    .replace('\\t', '\t')
                    .replace('\\r', '\r')
                    .strip()
                )

        return None

    def _attempt_prediction_repair(
        self,
        raw_response: str,
        prompt_snapshot: str,
        expected_issue_no: Optional[str],
        requested_targets,
        request_time_budget_seconds: Optional[float] = None
    ) -> Optional[dict]:
        text = self._prepare_response_text(raw_response)
        if not text or self._looks_like_schema_description(text):
            return None

        repair_prompt = self._build_prediction_repair_prompt(
            raw_response=raw_response,
            prompt_snapshot=prompt_snapshot,
            expected_issue_no=expected_issue_no,
            requested_targets=requested_targets
        )

        try:
            repaired = self._call_llm_with_metadata(
                repair_prompt,
                system_prompt=(
                    '你是 PC28 预测结果修复助手。'
                    '你只能把已有原始提示词和原始输出整理成最终 JSON。'
                    '禁止输出推理过程、字段说明、Markdown、代码块或额外解释。'
                ),
                max_output_tokens=self._prediction_repair_max_output_tokens(),
                json_output=True,
                request_time_budget_seconds=request_time_budget_seconds
            )
            repaired_raw_response = repaired.get('raw_response', '')
            prediction = self._parse_response(
                raw_response=repaired_raw_response,
                expected_issue_no=expected_issue_no,
                requested_targets=requested_targets
            )
        except Exception as exc:
            if self._normalize_ai_exception(exc).category == 'deadline':
                raise
            return None

        if not self._has_effective_prediction(prediction, requested_targets):
            return None

        return {
            'prediction': prediction,
            'raw_response': self._compose_repaired_prediction_trace(
                raw_response=raw_response,
                repaired_raw_response=repaired_raw_response
            )
        }

    def _build_prediction_repair_prompt(
        self,
        raw_response: str,
        prompt_snapshot: str,
        expected_issue_no: Optional[str],
        requested_targets
    ) -> str:
        target_labels = [self._target_label(target) for target in normalize_target_list(requested_targets)]
        issue_no = str(expected_issue_no or '').strip()

        return f"""下面有一段 PC28 模型原始输出，没有按要求稳定返回最终 JSON。

请基于“原始提示词”和“模型原始输出”整理出最终 JSON，不要输出任何解释。

硬性要求：
1. 只输出一个 JSON 对象。
2. 字段只允许：issue_no、predicted_number、predicted_big_small、predicted_odd_even、predicted_combo、confidence、reasoning_summary。
3. issue_no 固定输出为 {issue_no or 'null'}。
4. predicted_number 必须是 0-27 的整数或 null。
5. predicted_big_small 只能是 "大"、"小" 或 null。
6. predicted_odd_even 只能是 "单"、"双" 或 null。
7. predicted_combo 只能是 "大单"、"大双"、"小单"、"小双" 或 null。
8. confidence 只能是 0-1 之间的小数或 null。
9. reasoning_summary 不超过 30 个字。
10. 如果模型原始输出里已经明确给出结论，优先提取，不要改写方向。
11. 如果模型原始输出只明确给出大小/单双/组合方向，但缺少 predicted_number，可以结合原始提示词里的同一任务上下文补出一个与方向一致的保守和值；如果仍无法确定，则输出 null。
12. 如果任何字段无法从现有内容可靠确定，输出 null，禁止编造额外解释。

预测目标：{', '.join(target_labels) if target_labels else '未指定'}

原始提示词：
{prompt_snapshot}

模型原始输出：
{raw_response}
"""

    def _compose_repaired_prediction_trace(self, raw_response: str, repaired_raw_response: str) -> str:
        original = (raw_response or '').strip()
        repaired = (repaired_raw_response or '').strip()
        if not original:
            return repaired
        if not repaired:
            return original
        return f"[original]\n{original}\n\n[repair_json]\n{repaired}"

    def _normalize_prediction(self, payload: dict, expected_issue_no: Optional[str], requested_targets) -> dict:
        for nested_key in ('prediction', 'result', 'data'):
            nested_payload = payload.get(nested_key)
            if isinstance(nested_payload, dict):
                payload = nested_payload
                break

        targets = normalize_target_list(requested_targets)

        prediction_number = parse_pc28_number(
            self._first_payload_value(
                payload,
                'predicted_number',
                'number',
                'num',
                'sum',
                'total',
                '和值'
            )
        )
        prediction_big_small = normalize_big_small(
            self._first_payload_value(
                payload,
                'predicted_big_small',
                'big_small',
                '大小'
            )
        )
        prediction_odd_even = normalize_odd_even(
            self._first_payload_value(
                payload,
                'predicted_odd_even',
                'odd_even',
                '单双'
            )
        )
        prediction_combo = normalize_combo(
            self._first_payload_value(
                payload,
                'predicted_combo',
                'combo',
                '组合'
            )
        )

        if prediction_number is not None:
            derived = derive_pc28_attributes(prediction_number)
            if 'big_small' in targets and not prediction_big_small:
                prediction_big_small = derived['big_small']
            if 'odd_even' in targets and not prediction_odd_even:
                prediction_odd_even = derived['odd_even']
            if 'combo' in targets and not prediction_combo:
                prediction_combo = derived['combo']

        if prediction_combo and ('big_small' in targets or 'odd_even' in targets):
            if not prediction_big_small:
                prediction_big_small = prediction_combo[0]
            if not prediction_odd_even:
                prediction_odd_even = prediction_combo[1]

        if not prediction_combo and prediction_big_small and prediction_odd_even:
            prediction_combo = build_combo(prediction_big_small, prediction_odd_even)

        confidence = self._normalize_confidence(
            self._first_payload_value(payload, 'confidence', '置信度')
        )
        reasoning_summary = str(
            self._first_payload_value(
                payload,
                'reasoning_summary',
                'reasoning',
                'analysis',
                'justification',
                '说明',
                '理由'
            )
            or ''
        ).strip()

        issue_no = str(
            self._first_payload_value(payload, 'issue_no', 'nbr', '期号')
            or expected_issue_no
            or ''
        ).strip()

        return {
            'issue_no': issue_no,
            'prediction_number': prediction_number,
            'prediction_big_small': prediction_big_small,
            'prediction_odd_even': prediction_odd_even,
            'prediction_combo': prediction_combo,
            'confidence': confidence,
            'reasoning_summary': reasoning_summary
        }

    def _first_payload_value(self, payload: dict, *keys):
        for key in keys:
            value = payload.get(key)
            if value is not None and value != '':
                return value
        return None

    def _extract_from_text(self, text: str, expected_issue_no: Optional[str], requested_targets) -> dict:
        if self._looks_like_schema_description(text):
            raise ValueError('AI 返回的是字段说明文本，未给出最终预测结果')

        focused_text = self._focus_prediction_text(text)
        number = self._extract_number_from_text(focused_text) or self._extract_number_from_text(text)

        def search_field(pattern: str):
            return (
                re.search(pattern, focused_text, re.IGNORECASE)
                or re.search(pattern, text, re.IGNORECASE)
            )

        big_small_match = search_field(
            r'(?:predicted_big_small|预测大小|大小(?:判断|预测|结果)?|big[_\s-]*small)\s*[:：=是为]?\s*(大|小|big|small)(?!\s*(?:/|、|或|and|,|，))'
        )
        odd_even_match = search_field(
            r'(?:predicted_odd_even|预测单双|单双(?:判断|预测|结果)?|odd[_\s-]*even)\s*[:：=是为]?\s*(单|双|odd|even)(?!\s*(?:/|、|或|and|,|，))'
        )
        combo_match = search_field(
            r'(?:predicted_combo|预测组合|组合(?:判断|预测|结果)?|combo)\s*[:：=是为]?\s*(大单|大双|小单|小双|big\s*odd|big\s*even|small\s*odd|small\s*even)(?!\s*(?:/|、|或|and|,|，))'
        )

        prediction = self._normalize_prediction(
            {
                'issue_no': expected_issue_no,
                'predicted_number': number,
                'predicted_big_small': big_small_match.group(1) if big_small_match else None,
                'predicted_odd_even': odd_even_match.group(1) if odd_even_match else None,
                'predicted_combo': combo_match.group(1) if combo_match else None,
                'confidence': self._extract_confidence(text),
                'reasoning_summary': self._extract_reasoning_summary(focused_text)
            },
            expected_issue_no,
            requested_targets
        )
        if not self._has_effective_prediction(prediction, requested_targets):
            raise ValueError('无法从文本中提取有效预测，请返回最终 JSON 结果')
        return prediction

    def _extract_number_from_text(self, text: str) -> Optional[int]:
        patterns = [
            r'(?:predicted_number|prediction_number|预测号码|推荐号码|预测和值|和值预测|号码预测|最终预测(?:号码|和值)?|预测结果(?:号码|和值)?|预测结论(?:号码|和值)?|推荐(?:号码|和值)?|建议(?:号码|和值)?|号码|number|num)\s*[:：=是为]?\s*(\d{1,2})(?!\s*(?:[-~～]|到|至|/)\s*\d)',
            r'(?:和值|号码)\s*(?:预测|推荐|结果)?\s*[:：=是为]\s*(\d{1,2})(?!\s*(?:[-~～]|到|至|/)\s*\d)'
        ]
        for pattern in patterns:
            for match in re.finditer(pattern, text, re.IGNORECASE):
                number = parse_pc28_number(match.group(1))
                if number is not None:
                    return number
        return None

    def _focus_prediction_text(self, text: str) -> str:
        """优先在结论附近提取，避免把历史数据行当成最终预测。"""
        markers = (
            '最终预测',
            '最终结果',
            '预测结论',
            '综合判断',
            '综合结论',
            '推荐结果',
            '结论',
            '因此',
            '所以'
        )
        positions = [text.rfind(marker) for marker in markers]
        start = max(positions, default=-1)
        if start < 0:
            return text
        return text[start:]

    def _extract_reasoning_summary(self, text: str) -> str:
        summary = str(text or '').strip()
        if not summary:
            return ''
        summary = re.sub(r'^[-*#\s]+', '', summary)
        summary = re.sub(r'^(?:最终预测|预测结果|综合判断|结论)\s*[:：]?\s*', '', summary)
        return summary[:240]

    def _looks_like_schema_description(self, text: str) -> bool:
        lowered = str(text or '').lower()
        if not lowered:
            return False

        meta_contract_signals = [
            '输出 json',
            '输出json',
            'json 字段',
            '字段如下',
            '返回字段',
            'json schema',
            '字段示例'
        ]
        schema_keywords = [
            'predicted_number',
            'predicted_big_small',
            'predicted_odd_even',
            'predicted_combo',
            'reasoning_summary',
        ]
        schema_hits = sum(1 for keyword in schema_keywords if keyword in lowered)
        has_field_contract = (
            'predicted_number' in lowered
            and 'predicted_big_small' in lowered
            and 'predicted_odd_even' in lowered
        )
        has_meta_contract_signal = any(signal in lowered for signal in meta_contract_signals)
        has_value_range_hint = any(
            hint in lowered
            for hint in ['0-27', '0~27', '0到27', '0 至 27', '0-1', '0~1', '0到1', '0 至 1']
        )
        has_concrete_field_values = any(
            re.search(pattern, lowered, re.IGNORECASE)
            for pattern in [
                r'predicted_number\s*[:：=]\s*\d{1,2}(?!\s*(?:[-~～]|到|至|/)\s*\d)',
                r'predicted_big_small\s*[:：=]\s*(大|小|big|small)(?!\s*(?:/|、|或|and|,|，))',
                r'predicted_odd_even\s*[:：=]\s*(单|双|odd|even)(?!\s*(?:/|、|或|and|,|，))',
                r'predicted_combo\s*[:：=]\s*(大单|大双|小单|小双|big\s*odd|big\s*even|small\s*odd|small\s*even)(?!\s*(?:/|、|或|and|,|，))',
                r'confidence\s*[:：=]\s*[0-9]+(?:\.[0-9]+)?(?!\s*(?:[-~～]|到|至|/)\s*[0-9])'
            ]
        )
        if has_concrete_field_values:
            return False
        return (has_meta_contract_signal and (has_field_contract or has_value_range_hint)) or (schema_hits >= 3 and has_value_range_hint)

    def _extract_confidence(self, text: str) -> Optional[float]:
        match = re.search(
            r'(?:confidence|置信度)\s*[:：=为]?\s*([0-9]+(?:\.[0-9]+)?)(?!\s*(?:[-~～]|到|至|/)\s*[0-9])',
            text,
            re.IGNORECASE
        )
        if not match:
            return None
        return self._normalize_confidence(match.group(1))

    def _normalize_confidence(self, value) -> Optional[float]:
        if value is None or value == '':
            return None

        if isinstance(value, str):
            value = value.strip().replace('％', '%')
            if value.endswith('%'):
                value = value[:-1].strip()

        try:
            confidence = float(value)
        except (TypeError, ValueError):
            return None

        if confidence > 1:
            confidence = confidence / 100

        return max(0.0, min(confidence, 1.0))

    def _has_effective_prediction(self, prediction: dict, requested_targets) -> bool:
        targets = normalize_target_list(requested_targets)

        field_mapping = {
            'number': 'prediction_number',
            'big_small': 'prediction_big_small',
            'odd_even': 'prediction_odd_even',
            'combo': 'prediction_combo'
        }

        if 'number' in targets and prediction.get('prediction_number') is None:
            return False

        return any(prediction.get(field_mapping[target]) is not None for target in targets)

    def _target_label(self, target: str) -> str:
        mapping = {
            'number': '号码',
            'big_small': '大小',
            'odd_even': '单双',
            'combo': '组合'
        }
        return mapping.get(target, target)


AITrader = AIPredictor
