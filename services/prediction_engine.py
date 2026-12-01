"""
PC28 预测执行引擎
"""
from __future__ import annotations

import threading
from typing import Optional

import config
from ai_trader import AIPredictor
from services import external_prediction_service
from services import machine_prediction
from services.pc28_probability_models import BAYES_MODELS, DYNAMIC_WINDOWS
from services.prediction_guard import AIPredictionError, PredictionGuardService
from utils.pc28 import next_issue_no, normalize_target_list
from utils.predictor_engine import uses_ai_engine
from utils.timezone import get_current_utc_time_str


class PredictionEngine:
    def __init__(
        self,
        db,
        pc28_service,
        prediction_guard: PredictionGuardService | None = None,
        notification_service=None,
        notification_rule_engine=None
    ):
        self.db = db
        self.pc28_service = pc28_service
        self.prediction_guard = prediction_guard or PredictionGuardService(db)
        self.notification_service = notification_service
        self.notification_rule_engine = notification_rule_engine
        self._lock = threading.RLock()

    def generate_prediction(self, predictor_id: int, auto_mode: bool = False) -> dict:
        with self._lock:
            predictor = self.db.get_predictor(predictor_id, include_secret=True)
            if not predictor:
                raise ValueError('预测方案不存在')

            draws = self.pc28_service.sync_recent_draws(
                self.db,
                limit=max(config.PC28_SYNC_HISTORY, predictor['history_window'] + 5)
            )
            context = self._build_context(history_window=predictor['history_window'], draws=draws)
            return self._generate_prediction_locked(predictor, context, auto_mode=auto_mode)

    def settle_pending_predictions(self) -> list[dict]:
        with self._lock:
            sync_limit = config.PC28_SYNC_HISTORY
            oldest_pending_issue = self.db.get_oldest_pending_issue('pc28')
            if oldest_pending_issue:
                try:
                    latest_draw = self.pc28_service.fetch_recent_draws(limit=1)
                    latest_issue = int(latest_draw[0]['issue_no']) if latest_draw else int(oldest_pending_issue)
                    oldest_issue = int(oldest_pending_issue)
                    backlog_window = max(latest_issue - oldest_issue + 5, config.PC28_SYNC_HISTORY)
                    sync_limit = min(max(backlog_window, config.PC28_SYNC_HISTORY), 2000)
                except Exception:
                    sync_limit = config.PC28_SYNC_HISTORY

            synced_draws = self.pc28_service.sync_recent_draws(self.db, limit=sync_limit)
            pending_predictions = self.db.get_pending_predictions('pc28')
            settled = []
            oldest_synced_issue = None
            if synced_draws:
                try:
                    oldest_synced_issue = int(synced_draws[-1]['issue_no'])
                except (TypeError, ValueError, KeyError):
                    oldest_synced_issue = None

            for prediction in pending_predictions:
                draw = self.db.get_draw_by_issue('pc28', prediction['issue_no'])
                if not draw:
                    if oldest_synced_issue is not None:
                        try:
                            prediction_issue = int(prediction['issue_no'])
                        except (TypeError, ValueError):
                            prediction_issue = None
                        if prediction_issue is not None and prediction_issue < oldest_synced_issue:
                            expired_payload = {
                                **prediction,
                                'status': 'expired',
                                'error_message': '开奖已超出官方接口可追溯窗口，无法自动补结算',
                                'settled_at': get_current_utc_time_str()
                            }
                            self.db.upsert_prediction(expired_payload)
                    continue

                external_expired_payload = external_prediction_service.prepare_external_settlement_payload(
                    self.db, prediction, draw
                )
                if external_expired_payload:
                    self.db.upsert_prediction(external_expired_payload)
                    continue

                payload = {
                    **prediction,
                    'status': 'settled',
                    'actual_number': draw['result_number'],
                    'actual_big_small': draw['big_small'],
                    'actual_odd_even': draw['odd_even'],
                    'actual_combo': draw['combo'],
                    'hit_number': self._evaluate_hit(prediction.get('prediction_number'), draw['result_number'], prediction['requested_targets'], 'number'),
                    'hit_big_small': self._evaluate_hit(prediction.get('prediction_big_small'), draw['big_small'], prediction['requested_targets'], 'big_small'),
                    'hit_odd_even': self._evaluate_hit(prediction.get('prediction_odd_even'), draw['odd_even'], prediction['requested_targets'], 'odd_even'),
                    'hit_combo': self._evaluate_hit(prediction.get('prediction_combo'), draw['combo'], prediction['requested_targets'], 'combo'),
                    'settled_at': get_current_utc_time_str(),
                    'error_message': None
                }
                self.db.upsert_prediction(payload)
                settled_record = self.db.get_prediction_by_issue(prediction['predictor_id'], prediction['issue_no'])
                if settled_record:
                    settled.append(settled_record)

            return settled

    def run_auto_cycle(self) -> dict:
        with self._lock:
            settled = self.settle_pending_predictions()
            performance_notifications = self._evaluate_performance_notifications(settled)
            predictors = self.db.get_enabled_predictors(include_secret=True, exclude_auto_paused=True)
            if not predictors:
                return {
                    'settled_count': len(settled),
                    'performance_notifications': performance_notifications,
                    'predictions': []
                }

            max_window = max(predictor['history_window'] for predictor in predictors)
            draws = self.pc28_service.sync_recent_draws(
                self.db,
                limit=max(config.PC28_SYNC_HISTORY, max_window + 5)
            )
            shared_context = self._build_context(history_window=max_window, draws=draws)
            if self.pc28_service.trusted_execution_enabled and not shared_context.get('next_issue_no'):
                return {'settled_count': len(settled), 'performance_notifications': performance_notifications,
                        'predictions': [], 'skip_reason': 'pc28_trusted_draw_unavailable'}

            prediction_results = []
            bayes_batch_cache = {}
            # 本地算法先落库，避免共识信号等待前面的 AI 网络请求或超时。
            for predictor in sorted(predictors, key=uses_ai_engine):
                try:
                    context = {**shared_context, 'recent_draws': shared_context['recent_draws'][:predictor['history_window']]}
                    algorithm = predictor.get('algorithm_key')
                    if predictor.get('engine_type') == 'machine' and (algorithm in BAYES_MODELS or algorithm in DYNAMIC_WINDOWS):
                        context['_pc28_bayes_batch_cache'] = bayes_batch_cache
                    result = self._generate_prediction_locked(
                        predictor,
                        context,
                        auto_mode=True
                    )
                    prediction_results.append({
                        'predictor_id': predictor['id'],
                        'issue_no': result.get('issue_no'),
                        'status': result.get('status')
                    })
                except Exception as exc:
                    prediction_results.append({
                        'predictor_id': predictor['id'],
                        'status': 'failed',
                        'error': str(exc)
                    })

            return {
                'settled_count': len(settled),
                'performance_notifications': performance_notifications,
                'predictions': prediction_results
            }

    def _evaluate_performance_notifications(self, settled: list[dict]) -> list[dict]:
        if not settled or not self.notification_service or not self.notification_rule_engine:
            return []
        if not self.notification_service.get_settings().get('enabled'):
            return []

        results = []
        predictor_ids = sorted({
            int(item.get('predictor_id') or 0)
            for item in settled
            if int(item.get('predictor_id') or 0) > 0
        })
        for predictor_id in predictor_ids:
            predictor = self.db.get_predictor(predictor_id, include_secret=False)
            if not predictor:
                continue
            for evaluation in self.notification_rule_engine.evaluate_predictor(predictor):
                delivery = None
                if evaluation.get('status') == 'triggered':
                    delivery = self.notification_service.notify_performance_threshold(predictor, evaluation)
                self.notification_rule_engine.mark_evaluated(evaluation)
                results.append({
                    'predictor_id': predictor_id,
                    'subscription_id': int((evaluation.get('subscription') or {}).get('id') or 0),
                    'rule_id': (evaluation.get('rule') or {}).get('id'),
                    'status': evaluation.get('status'),
                    'error_message': evaluation.get('error_message'),
                    'delivery_id': delivery.get('id') if delivery else None
                })
        return results

    def _build_context(self, history_window: int, draws: Optional[list[dict]] = None) -> dict:
        recent_draws = draws or []
        if not self.pc28_service.trusted_execution_enabled:
            latest_draw = recent_draws[0] if recent_draws else None
            keno_snapshot = self.pc28_service.fetch_keno_snapshot(recent_draws=recent_draws[:1])
            next_issue = self.pc28_service._resolve_next_issue_no(
                keno_snapshot.get('next_issue_no'),
                next_issue_no(latest_draw['issue_no']) if latest_draw else None
            )
            return {
                'latest_draw': latest_draw,
                'next_issue_no': next_issue,
                'countdown': keno_snapshot.get('countdown', '00:00:00'),
                'recent_draws': recent_draws[:history_window],
                'omission_preview': {}, 'today_preview': {}, 'preview': {},
            }
        anchor = self.db.get_pc28_trusted_draw()
        # The feed that contains the verified head is used for model input; never
        # fall back to the numerically largest historical draw.
        trusted_issue = str((anchor or {}).get('issue_no') or '')
        trusted_draw = next((draw for draw in recent_draws if str(draw['issue_no']) == trusted_issue), None)
        if trusted_draw is None:
            return {'next_issue_no': '', 'recent_draws': []}
        keno_snapshot = self.pc28_service.fetch_keno_snapshot(recent_draws=[trusted_draw])
        omission_stats = self.pc28_service.fetch_omission_stats()
        today_stats = self.pc28_service.fetch_today_stats()

        preview = {}
        try:
            preview = self.pc28_service.fetch_preview()
        except Exception:
            preview = {}

        latest_draw = trusted_draw
        next_issue = self.pc28_service.get_execution_target(self.db)
        if next_issue != next_issue_no(trusted_issue):
            next_issue = ''

        return {
            'latest_draw': latest_draw,
            'next_issue_no': next_issue,
            'countdown': keno_snapshot.get('countdown', '00:00:00'),
            'recent_draws': recent_draws[:history_window],
            'omission_preview': self.pc28_service._build_omission_preview(omission_stats),
            'today_preview': self.pc28_service._build_today_preview(today_stats),
            'preview': preview
        }

    def _generate_prediction_locked(self, predictor: dict, context: dict, auto_mode: bool = False) -> dict:
        issue_no = context.get('next_issue_no')
        if not issue_no:
            raise ValueError('无法确定下一期期号')

        existing_prediction = self.db.get_prediction_by_issue(predictor['id'], issue_no)
        if existing_prediction and existing_prediction['status'] in {'pending', 'settled'}:
            return existing_prediction
        if auto_mode and existing_prediction and existing_prediction['status'] == 'failed':
            if self._should_retry_failed_prediction(existing_prediction, context):
                existing_prediction = None
            else:
                return existing_prediction

        if external_prediction_service.is_external_predictor(predictor):
            adoption = external_prediction_service.adopt_prediction_for_predictor(self.db, predictor, issue_no)
            if adoption.get('status') == 'created':
                saved = self.db.get_prediction_by_issue(predictor['id'], issue_no)
                if saved and self.notification_service and saved.get('status') == 'pending':
                    self.notification_service.notify_prediction_created(
                        predictor=predictor,
                        prediction=saved,
                        lottery_type='pc28'
                    )
                return saved or {'predictor_id': predictor['id'], 'issue_no': issue_no, 'status': 'pending'}
            return {
                'predictor_id': predictor['id'],
                'issue_no': issue_no,
                'status': adoption.get('status') or 'skipped',
                'reason': adoption.get('reason')
            }

        prompt_snapshot = ''
        raw_response = ''
        normalized_targets = normalize_target_list(predictor.get('prediction_targets'))
        try:
            if uses_ai_engine(predictor):
                predictor_client = AIPredictor(
                    api_key=predictor['api_key'],
                    api_url=predictor['api_url'],
                    model_name=predictor['model_name'],
                    api_mode=predictor.get('api_mode', 'auto'),
                    temperature=predictor['temperature']
                )
                prediction, raw_response, prompt_snapshot = predictor_client.predict_next_issue(context, predictor)
            else:
                prediction, raw_response, prompt_snapshot = machine_prediction.predict_pc28(context, predictor)
            payload = {
                'predictor_id': predictor['id'],
                'lottery_type': predictor.get('lottery_type', 'pc28'),
                'issue_no': issue_no,
                'requested_targets': normalized_targets,
                'prediction_number': prediction.get('prediction_number'),
                'prediction_big_small': prediction.get('prediction_big_small'),
                'prediction_odd_even': prediction.get('prediction_odd_even'),
                'prediction_combo': prediction.get('prediction_combo'),
                'confidence': prediction.get('confidence'),
                'reasoning_summary': prediction.get('reasoning_summary'),
                'raw_response': raw_response,
                'prompt_snapshot': prompt_snapshot,
                'status': 'pending',
                'error_message': None,
                'actual_number': None,
                'actual_big_small': None,
                'actual_odd_even': None,
                'actual_combo': None,
                'hit_number': None,
                'hit_big_small': None,
                'hit_odd_even': None,
                'hit_combo': None,
                'settled_at': None
            }
            self.db.upsert_prediction(payload)
            if self.prediction_guard and uses_ai_engine(predictor):
                self.prediction_guard.record_success(predictor['id'])
            saved = self.db.get_prediction_by_issue(predictor['id'], issue_no) or payload
            if self.notification_service and saved.get('status') == 'pending':
                self.notification_service.notify_prediction_created(
                    predictor=predictor,
                    prediction=saved,
                    lottery_type='pc28'
                )
            return saved
        except AIPredictionError as exc:
            raw_response = getattr(exc, 'raw_response', raw_response)
            prompt_snapshot = getattr(exc, 'prompt_snapshot', prompt_snapshot)
            payload = {
                'predictor_id': predictor['id'],
                'lottery_type': predictor.get('lottery_type', 'pc28'),
                'issue_no': issue_no,
                'requested_targets': normalized_targets,
                'prediction_number': None,
                'prediction_big_small': None,
                'prediction_odd_even': None,
                'prediction_combo': None,
                'confidence': None,
                'reasoning_summary': '',
                'raw_response': raw_response,
                'prompt_snapshot': prompt_snapshot,
                'status': 'failed',
                'error_message': str(exc),
                'actual_number': None,
                'actual_big_small': None,
                'actual_odd_even': None,
                'actual_combo': None,
                'hit_number': None,
                'hit_big_small': None,
                'hit_odd_even': None,
                'hit_combo': None,
                'settled_at': None
            }
            self.db.upsert_prediction(payload)
            if auto_mode and uses_ai_engine(predictor) and getattr(exc, 'category', '') != 'deadline':
                self.prediction_guard.record_ai_failure(
                    predictor['id'],
                    exc,
                    failure_key=f'pc28:{issue_no}'
                )
            return self.db.get_prediction_by_issue(predictor['id'], issue_no) or payload
        except Exception as exc:
            raw_response = getattr(exc, 'raw_response', raw_response)
            prompt_snapshot = getattr(exc, 'prompt_snapshot', prompt_snapshot)
            payload = {
                'predictor_id': predictor['id'],
                'lottery_type': predictor.get('lottery_type', 'pc28'),
                'issue_no': issue_no,
                'requested_targets': normalized_targets,
                'prediction_number': None,
                'prediction_big_small': None,
                'prediction_odd_even': None,
                'prediction_combo': None,
                'confidence': None,
                'reasoning_summary': '',
                'raw_response': raw_response,
                'prompt_snapshot': prompt_snapshot,
                'status': 'failed',
                'error_message': str(exc),
                'actual_number': None,
                'actual_big_small': None,
                'actual_odd_even': None,
                'actual_combo': None,
                'hit_number': None,
                'hit_big_small': None,
                'hit_odd_even': None,
                'hit_combo': None,
                'settled_at': None
            }
            self.db.upsert_prediction(payload)
            return self.db.get_prediction_by_issue(predictor['id'], issue_no) or payload

    def _should_retry_failed_prediction(self, existing_prediction: dict, context: dict) -> bool:
        if str(existing_prediction.get('status') or '').strip() != 'failed':
            return False
        error_message = str(existing_prediction.get('error_message') or '').strip()
        if not error_message:
            return False
        if '已跳过 AI 调用' not in error_message:
            return False
        countdown_seconds = self._parse_countdown_seconds(context.get('countdown'))
        if countdown_seconds is None:
            return True
        request_budget_seconds = countdown_seconds - int(getattr(config, 'PC28_PREDICTION_CUTOFF_BUFFER_SECONDS', 20))
        return request_budget_seconds >= int(getattr(config, 'PC28_PREDICTION_MIN_REQUEST_WINDOW_SECONDS', 8))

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

    def _evaluate_hit(self, predicted_value, actual_value, targets: list[str], target_name: str):
        if target_name not in targets:
            return None
        if predicted_value is None:
            return None
        return 1 if predicted_value == actual_value else 0
