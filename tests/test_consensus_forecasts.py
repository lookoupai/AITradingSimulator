from datetime import datetime, timedelta
import importlib.util
import tempfile
import unittest

from database import Database


class ConsensusForecastTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.db = Database(self.directory.name + '/test.db')
        self.db.init_db()
        self.now = datetime(2026, 12, 4, 4, 0, 0)
        self.analysis = {
            'lottery_type': 'pc28', 'window_days': 7, 'predictors': [{'id': 1}, {'id': 2}],
            'today_recommendations': [{
                'event_key': '100', 'fields': [{
                    'field': 'combo', 'consensus_value': '小单', 'agree_count': 2,
                    'decision_status': 'candidate', 'evidence_status': 'no_edge',
                    'current_baselines': {'小单': .269, '大双': .269},
                    'candidate_methods': {'quality': {'value': '大双'}, 'diversified': {'value': None}},
                }],
            }],
        }

    def tearDown(self):
        self.directory.cleanup()

    def service(self):
        self.assertIsNotNone(importlib.util.find_spec('services.consensus_forecast_service'))
        from services import consensus_forecast_service
        return consensus_forecast_service

    def test_refresh_cannot_rewrite_first_forecast(self):
        service = self.service()
        target = ('100', self.now + timedelta(minutes=2))
        service.record_consensus_forecasts(self.db, self.analysis, now=self.now, pc28_target=target)
        self.analysis['today_recommendations'][0]['fields'][0]['consensus_value'] = '大双'
        service.record_consensus_forecasts(self.db, self.analysis, now=self.now + timedelta(seconds=10), pc28_target=target)
        conn = self.db.get_connection()
        try:
            rows = conn.execute('SELECT method, value FROM consensus_forecasts ORDER BY method').fetchall()
        finally:
            conn.close()
        self.assertEqual(len(rows), 3)
        self.assertEqual(dict(rows)['majority'], '小单')

    def test_expired_target_cannot_be_recorded(self):
        service = self.service()
        service.record_consensus_forecasts(self.db, self.analysis, now=self.now, pc28_target=('100', self.now))
        conn = self.db.get_connection()
        try:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM consensus_forecasts').fetchone()[0], 0)
        finally:
            conn.close()

    def test_football_after_kickoff_cannot_be_recorded(self):
        service = self.service()
        self.analysis['lottery_type'] = 'jingcai_football'
        field = self.analysis['today_recommendations'][0]['fields'][0]
        field.update(field='spf', consensus_value='胜', event_time='2026-12-04 12:00:00')
        service.record_consensus_forecasts(self.db, self.analysis, now=self.now)
        conn = self.db.get_connection()
        try:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM consensus_forecasts').fetchone()[0], 0)
        finally:
            conn.close()

    def test_recorded_result_is_scored_once_without_rewriting_prediction(self):
        service = self.service()
        service.record_consensus_forecasts(self.db, self.analysis, now=self.now,
                                          pc28_target=('100', self.now + timedelta(minutes=2)))
        conn = self.db.get_connection()
        with conn:
            conn.execute("INSERT INTO lottery_draws(lottery_type,issue_no,open_time,combo,result_number,result_number_text,big_small,odd_even) VALUES('pc28','100','2026-12-04 12:03:00','小单',13,'13','小','单')")
        conn.close()
        before = service.recorded_performance(self.db, self.analysis, now=self.now + timedelta(minutes=1))
        self.assertEqual(before['fields']['combo']['majority']['total'], 0)
        after = service.recorded_performance(self.db, self.analysis, now=self.now + timedelta(minutes=4))
        self.assertEqual(after['fields']['combo']['majority']['hit'], 1)
        self.assertEqual(after['fields']['combo']['quality']['hit'], 0)
        self.assertEqual(after['fields']['combo']['diversified']['abstained'], 1)
        self.assertEqual(after, service.recorded_performance(self.db, self.analysis, now=self.now + timedelta(minutes=4)))

    def test_configuration_change_does_not_mix_recorded_results(self):
        service = self.service()
        service.record_consensus_forecasts(self.db, self.analysis, now=self.now,
                                          pc28_target=('100', self.now + timedelta(minutes=2)))
        self.analysis['window_days'] = 30
        self.assertEqual(service.recorded_performance(self.db, self.analysis, now=self.now)['fields'], {})


if __name__ == '__main__':
    unittest.main()
