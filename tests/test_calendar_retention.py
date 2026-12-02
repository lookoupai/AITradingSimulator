from __future__ import annotations

import unittest
from datetime import datetime
from unittest.mock import patch

from tests import test_pc28_retention as retention_fixtures
from tests.support import fresh_app_harness


class CalendarPolicyTests(unittest.TestCase):
    def policy(self, now, months=3):
        from utils.retention import pc28_retention_policy
        return pc28_retention_policy(60, 365, prediction_retention_months=months,
                                    now=datetime.fromisoformat(now))

    def test_calendar_examples_and_year_boundary(self):
        for now, expected in (
            ('2026-11-27T04:00:00+00:00', '2026-09-01'),
            ('2026-12-01T00:00:00+08:00', '2026-10-01'),
            ('2027-01-15T12:00:00+08:00', '2026-11-01'),
            ('2028-03-31T12:00:00+08:00', '2028-01-01'),
            ('2028-04-30T12:00:00+08:00', '2028-02-01'),
        ):
            with self.subTest(now=now):
                result = self.policy(now)
                self.assertEqual(result['prediction_cutoff_date'], expected)
                self.assertEqual(result['prediction_retention_mode'], 'calendar_months')
                self.assertEqual(result['prediction_retention_months'], 3)

    def test_beijing_month_switch_at_utc_1600(self):
        self.assertEqual(self.policy('2026-11-30T15:59:59+00:00')['prediction_cutoff_date'], '2026-09-01')
        self.assertEqual(self.policy('2026-11-30T16:00:00+00:00')['prediction_cutoff_date'], '2026-10-01')

    def test_explicit_legacy_days_and_independent_draw_retention(self):
        result = self.policy('2026-11-27T04:00:00+00:00', months=0)
        self.assertEqual(result['prediction_cutoff_date'], '2026-09-28')
        self.assertEqual(result['prediction_retention_mode'], 'days')
        self.assertEqual(result['draw_cutoff_date'], '2025-11-27')
        self.assertEqual(self.policy('2026-11-27T04:00:00+00:00')['draw_cutoff_date'], result['draw_cutoff_date'])

    def test_invalid_months_fail_before_maintenance(self):
        for months in (-1, 121, True, 2.5, '3'):
            with self.subTest(months=months), self.assertRaises(ValueError):
                self.policy('2026-11-27T04:00:00+00:00', months)


class CalendarMaintenanceTests(unittest.TestCase):
    setUp = retention_fixtures.PC28RetentionTests.setUp
    tearDown = retention_fixtures.PC28RetentionTests.tearDown

    def seed(self, issue, created, status='settled', draw_date=None, hit=1):
        self.db.upsert_prediction(dict(predictor_id=self.predictor_id, lottery_type='pc28', issue_no=issue,
            requested_targets=['big_small'], prediction_big_small='大', actual_big_small='大',
            hit_big_small=hit if status=='settled' else None, status=status))
        with self.db.get_connection() as conn:
            conn.execute('UPDATE predictions SET created_at=?,updated_at=? WHERE predictor_id=? AND issue_no=?',
                         (created,created,self.predictor_id,issue))
        if draw_date:
            self.db.upsert_draws('pc28',[dict(issue_no=issue,draw_date=draw_date,draw_time='00:02:30',
                open_time=draw_date+' 00:02:30',result_number=14,result_number_text='14',
                big_small='大',odd_even='双',combo='大双',source_payload='{}')])

    def run_calendar(self, now):
        return self.db.run_pc28_data_retention_maintenance(60,365,prediction_retention_months=3,
                                                         now=datetime.fromisoformat(now))

    def test_month_cutoff_boundary_pending_and_stats_are_preserved(self):
        self.seed('300','2026-08-31 15:59:59')  # 北京 8月31日23:59:59
        self.seed('301','2026-08-31 16:00:00')  # 北京 9月1日00:00:00
        self.seed('302','2026-09-15 04:00:00')
        self.seed('303','2026-10-15 04:00:00')
        self.seed('304','2026-11-15 04:00:00')
        self.seed('305','2025-01-01 00:00:00',status='pending',draw_date='2025-01-01')
        before=self.db.get_predictor_stats(self.predictor_id)
        result=self.run_calendar('2026-11-27T04:00:00+00:00')
        self.assertEqual(result['prediction_cutoff_date'],'2026-09-01')
        self.assertEqual(result['deleted_prediction_rows'],1)
        self.assertEqual({r['issue_no'] for r in self.db.get_recent_predictions(self.predictor_id,limit=None)},
                         {'301','302','303','304','305'})
        after=self.db.get_predictor_stats(self.predictor_id)
        for key in ('total_predictions','settled_predictions','pending_predictions','big_small_hit_rate'):
            self.assertEqual(before[key],after[key])
        self.assertEqual(self.run_calendar('2026-11-27T04:00:00+00:00')['deleted_prediction_rows'],0)
        self.assertIn('305',{d['issue_no'] for d in self.db.get_recent_draws('pc28',limit=None)})

    def test_prediction_generated_previous_month_keeps_first_target_draw(self):
        self.seed('310','2026-08-31 15:59:00',draw_date='2026-09-01')
        self.seed('311','2026-08-30 15:59:00',draw_date='2026-08-31')
        result=self.run_calendar('2026-11-27T04:00:00+00:00')
        self.assertEqual(result['deleted_prediction_rows'],1)
        self.assertEqual([r['issue_no'] for r in self.db.get_recent_predictions(self.predictor_id,limit=None)],['310'])
        self.assertEqual(self.run_calendar('2026-12-01T00:00:00+08:00')['deleted_prediction_rows'],1)
        self.assertEqual(len(self.db.get_recent_draws('pc28',limit=None)),2)

    def test_boundary_archived_next_month_preserves_streak_order(self):
        for issue, hit in (('320', 0), ('321', 1), ('322', 1), ('323', 0)):
            self.seed(issue, '2026-08-31 15:59:00', hit=hit,
                      draw_date='2026-09-01' if issue == '323' else '2026-08-31')
        before = self.db.get_predictor_stats(self.predictor_id)['metrics']['big_small']['overall']
        self.run_calendar('2026-11-27T04:00:00+00:00')
        self.assertEqual(self.db.get_predictor_stats(self.predictor_id)['metrics']['big_small']['overall'], before)
        self.run_calendar('2026-12-01T00:00:00+08:00')
        after = self.db.get_predictor_stats(self.predictor_id)
        self.assertEqual(after['metrics']['big_small']['overall'], before)
        self.assertEqual(after['streaks']['historical_max_miss_streak'], 1)


class CalendarApplicationTests(unittest.TestCase):
    def test_cycle_log_summarizes_repeats_and_always_reports_slow_or_failed_cycles(self):
        with fresh_app_harness() as harness:
            module = harness.module
            log = module._CycleLog()
            with patch.object(module, '_log_runtime_event') as emit, patch.object(module.time, 'monotonic', side_effect=[0, 10, 300, 301, 302]):
                for duration in (40, 50, 60, 1200):
                    log.record('test', {}, 1000, duration)
                log.record('test', {'predictions': [{'status': 'failed'}]}, 1000, 1)
            self.assertEqual([call.args[0] for call in emit.call_args_list], ['info', 'info', 'warning', 'warning'])
            summary = emit.call_args_list[1].kwargs
            self.assertEqual((summary['previous_unchanged_cycles'], summary['previous_unchanged_max_ms']), (1, 50))

    def test_scheduler_and_admin_use_configured_calendar_policy(self):
        with fresh_app_harness() as harness:
            module = harness.module
            with patch.multiple(module.config, AUTO_PREDICTION=True,
                                PC28_PREDICTION_RETENTION_MONTHS=3,
                                PC28_PREDICTION_RETENTION_DAYS=60,
                                PC28_DRAW_RETENTION_DAYS=365), \
                 patch.object(module.lottery_runtime, 'run_pc28_cycle', return_value={}), \
                 patch.object(module, '_snapshot_pc28_draw_state', return_value={}), \
                 patch.object(module.time, 'monotonic', return_value=1000000), \
                 patch.object(module.time, 'sleep', side_effect=lambda _: setattr(module.config, 'AUTO_PREDICTION', False)), \
                 patch.object(module.db, 'run_pc28_data_retention_maintenance',
                              wraps=module.db.run_pc28_data_retention_maintenance) as maintenance:
                module.pc28_prediction_loop()
                maintenance.assert_called_once_with(60, 365, prediction_retention_months=3)
                scheduler = module._build_admin_dashboard_data()['scheduler']
                self.assertEqual(scheduler['pc28_prediction_retention_mode'], 'calendar_months')
                self.assertEqual(scheduler['pc28_prediction_retention_months'], 3)
                self.assertIsNone(scheduler['pc28_prediction_retention_days'])
                self.assertEqual(scheduler['pc28_prediction_cutoff_date'][-3:], '-01')
                self.assertEqual(scheduler['pc28_draw_retention_days'], 365)

