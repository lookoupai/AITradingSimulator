from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import importlib
import unittest
from unittest.mock import patch

from tests.support import create_predictor, fresh_app_harness


class PC28ExportOptimizationTests(unittest.TestCase):
    def setUp(self):
        self.context = fresh_app_harness()
        self.harness = self.context.__enter__()
        self.addCleanup(self.context.__exit__, None, None, None)
        self.db = self.harness.db
        self.client, user_id = self.harness.make_client()
        self.ids = [create_predictor(self.harness, user_id, 'pc28', name=f'pool-{i}') for i in range(3)]
        self.service = importlib.import_module('services.consensus_analysis_service')
        for issue in range(100, 112):
            for position, pid in enumerate(self.ids):
                self.vote(pid, str(issue), status='settled', combo=('大单', '小双')[(issue + position) % 2], hit=issue % 3 != 0)
        for pid in self.ids:
            self.vote(pid, '120')

    def vote(self, pid, issue='120', *, status='pending', combo='大单', hit=True):
        self.db.upsert_prediction({
            'predictor_id': pid, 'issue_no': issue, 'requested_targets': ['big_small', 'odd_even', 'combo'],
            'prediction_big_small': combo[0], 'prediction_odd_even': combo[1], 'prediction_combo': combo,
            'status': status, 'hit_big_small': int(hit) if status == 'settled' else None,
            'hit_odd_even': int(hit) if status == 'settled' else None,
            'hit_combo': int(hit) if status == 'settled' else None,
        })

    def export(self, **kwargs):
        return self.service.build_pc28_consensus_execution_export(self.db, predictor_ids=self.ids, **kwargs)

    def history(self):
        return self.service._pc28_execution_history(self.db, self.ids, 'odd_even', 7, pairs=False)

    def test_lightweight_exports_match_full_analysis_for_each_field_and_mode(self):
        legacy = self.service.build_consensus_analysis(self.db, user_id=None, lottery_type='pc28', predictor_ids=self.ids, time_window_days=7)
        for field in ('big_small', 'odd_even', 'combo'):
            for best_pair in (False, True):
                with self.subTest(field=field, best_pair=best_pair):
                    fn = self.service.build_pc28_best_pair_execution_export if best_pair else self.service.build_pc28_consensus_execution_export
                    kwargs = dict(predictor_ids=self.ids, field=field, time_window_days=7, min_historical_rate=0, min_historical_sample=1)
                    actual = fn(self.db, **kwargs)
                    with patch.object(self.service, '_build_pc28_execution_analysis', return_value=legacy):
                        expected = fn(self.db, **kwargs)
                    for payload in (actual, expected):
                        payload.pop('generated_at', None)
                        for item in payload['items']:
                            item.pop('published_at', None)
                    self.assertEqual(actual, expected)

    def test_missing_votes_skip_history_and_late_vote_is_immediately_visible(self):
        self.vote(self.ids[0], '121')
        with patch.object(self.service, '_pc28_execution_history', wraps=self.service._pc28_execution_history) as history:
            first = self.export()
            self.assertEqual(first['items'], [])
            history.assert_not_called()
            for pid in self.ids[1:]:
                self.vote(pid, '121')
            second = self.export()
            self.assertEqual(second['items'][0]['issue_no'], '121')
            history.assert_called_once()

    def test_best_pair_does_not_fall_back_when_latest_issue_lacks_target_field(self):
        self.db.upsert_prediction({'predictor_id': self.ids[0], 'issue_no': '121',
                                   'requested_targets': ['big_small'], 'prediction_big_small': '大', 'status': 'pending'})
        result = self.service.build_pc28_best_pair_execution_export(
            self.db, predictor_ids=self.ids, field='combo', require_full_pool=False,
            min_historical_rate=0, min_historical_sample=1,
        )
        self.assertEqual(result['items'], [])

    def test_history_reused_for_pending_updates_and_scheduler_heartbeats(self):
        with patch.object(self.service, '_build_consensus_by_count', wraps=self.service._build_consensus_by_count) as build:
            self.export()
            self.db.heartbeat_scheduler('test-scheduler', 'owner')
            self.vote(self.ids[0], combo='小双')
            response = self.export()
            self.assertEqual(response['items'][0]['signals'][0]['bet_value'], '单')
            self.assertEqual(build.call_count, 1)

    def test_settlement_correction_deletion_and_other_writer_invalidate_history(self):
        with patch.object(self.service, '_build_consensus_by_count', wraps=self.service._build_consensus_by_count) as build:
            self.history()
            self.vote(self.ids[0], '120', status='settled')
            self.history()
            conn = self.db.get_connection()
            try:
                conn.execute('UPDATE predictions SET hit_odd_even=0 WHERE predictor_id=? AND issue_no=?', (self.ids[0], '120'))
                conn.commit()
                self.history()
                conn.execute('DELETE FROM predictions WHERE predictor_id=? AND issue_no=?', (self.ids[0], '120'))
                conn.commit()
            finally:
                conn.close()
            self.history()
            self.assertEqual(build.call_count, 4)

    def test_disabling_pool_member_uses_new_pool(self):
        self.export()
        self.db.update_predictor(self.ids[2], {'enabled': False})
        result = self.export()
        self.assertEqual(result['predictor_ids'], self.ids[:2])

    def test_window_expiry_invalidates_without_any_write(self):
        now = datetime.utcnow().replace(microsecond=0)
        oldest = (now - timedelta(days=7)).strftime('%Y-%m-%d %H:%M:%S')
        conn = self.db.get_connection()
        conn.execute("UPDATE predictions SET created_at=? WHERE status='settled'", (oldest,))
        conn.commit()
        conn.close()
        cache_module = importlib.import_module('services.pc28_history_cache')
        with patch.object(self.service, 'datetime', wraps=datetime) as clock, patch.object(cache_module.time, 'monotonic', return_value=100):
            clock.utcnow.return_value = now
            self.assertTrue(self.history()['consensus_by_count']['odd_even'])
            clock.utcnow.return_value = now + timedelta(seconds=2)
            with patch.object(cache_module.time, 'monotonic', return_value=102):
                self.assertEqual(self.history()['consensus_by_count']['odd_even'], [])

    def test_concurrent_identical_history_requests_build_once(self):
        with patch.object(self.service, '_build_consensus_by_count', wraps=self.service._build_consensus_by_count) as build:
            with ThreadPoolExecutor(max_workers=6) as executor:
                results = list(executor.map(lambda _: self.history(), range(6)))
            self.assertTrue(all(item == results[0] for item in results))
            self.assertEqual(build.call_count, 1)

    def test_latest_numeric_index_preserves_variable_length_issue_order(self):
        self.vote(self.ids[0], '999')
        self.vote(self.ids[0], '1000')
        self.assertEqual(self.db.get_latest_prediction(self.ids[0])['issue_no'], '1000')
        conn = self.db.get_connection()
        try:
            plan = conn.execute('EXPLAIN QUERY PLAN SELECT * FROM predictions WHERE predictor_id=? ORDER BY CAST(issue_no AS INTEGER) DESC LIMIT 1', (self.ids[0],)).fetchall()
        finally:
            conn.close()
        self.assertFalse(any('TEMP B-TREE' in row[3] for row in plan))

    def test_consensus_etag_is_stable_but_late_votes_change_it(self):
        url = '/api/export/consensus/pc28/signals?predictor_ids=' + ','.join(map(str, self.ids))
        self.vote(self.ids[0], '121')
        first = self.client.get(url)
        self.assertEqual(first.status_code, 200)
        self.assertEqual(first.get_json()['items'], [])
        etag = first.headers['ETag']
        unchanged = self.client.get(url, headers={'If-None-Match': etag})
        self.assertEqual(unchanged.status_code, 304)
        self.assertEqual(unchanged.data, b'')
        for pid in self.ids[1:]:
            self.vote(pid, '121')
        changed = self.client.get(url, headers={'If-None-Match': etag})
        self.assertEqual(changed.status_code, 200)
        self.assertNotEqual(changed.headers['ETag'], etag)
        self.assertEqual(changed.get_json()['items'][0]['issue_no'], '121')
        later = datetime.utcnow() + timedelta(seconds=20)
        with patch.object(self.service, 'datetime', wraps=datetime) as clock:
            clock.utcnow.return_value = later
            self.assertEqual(self.client.get(url, headers={'If-None-Match': changed.headers['ETag']}).status_code, 304)

    def test_best_pair_etag_changes_when_history_is_corrected(self):
        url = '/api/export/consensus/pc28/best-pair-signals?min_historical_rate=0&min_historical_sample=1&predictor_ids=' + ','.join(map(str, self.ids))
        first = self.client.get(url)
        self.assertEqual(first.status_code, 200)
        self.assertEqual(self.client.get(url, headers={'If-None-Match': first.headers['ETag']}).status_code, 304)
        conn = self.db.get_connection()
        conn.execute("UPDATE predictions SET hit_combo=0 WHERE status='settled'")
        conn.commit()
        conn.close()
        changed = self.client.get(url, headers={'If-None-Match': first.headers['ETag']})
        self.assertEqual(changed.status_code, 200)
        self.assertNotEqual(changed.headers['ETag'], first.headers['ETag'])

    def test_ordinary_signal_conditional_request_still_checks_permissions(self):
        url = f'/api/export/predictors/{self.ids[0]}/signals'
        anonymous = self.harness.app.test_client()
        first = anonymous.get(url)
        self.assertEqual(first.status_code, 200)
        self.assertIn('private', first.headers['Cache-Control'])
        headers = {'If-None-Match': first.headers['ETag']}
        self.assertEqual(anonymous.get(url, headers=headers).status_code, 304)
        self.db.update_predictor(self.ids[0], {'share_level': 'stats_only', 'share_predictions': False})
        self.assertEqual(anonymous.get(url, headers=headers).status_code, 403)
        self.assertEqual(self.client.get(url).status_code, 200)

    def test_request_parameters_and_pending_updates_change_ordinary_etag(self):
        url = f'/api/export/predictors/{self.ids[0]}/signals'
        first = self.client.get(url)
        self.vote(self.ids[0], combo='小双')
        changed = self.client.get(url, headers={'If-None-Match': first.headers['ETag']})
        self.assertEqual(changed.status_code, 200)
        grouped = self.client.get(url + '?include_group_plays=1', headers={'If-None-Match': changed.headers['ETag']})
        self.assertEqual(grouped.status_code, 200)


if __name__ == '__main__':
    unittest.main()
