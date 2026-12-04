from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta
import importlib.util
import unittest

from tests.test_consensus_reliability import prediction


class ConsensusValidationTests(unittest.TestCase):
    def replay(self, items, **kwargs):
        spec = importlib.util.find_spec('services.consensus_validation')
        self.assertIsNotNone(spec, '需要独立的逐期验证模块')
        from services.consensus_validation import run_walk_forward
        return run_walk_forward(items, lottery_type='pc28', fields=[{'key': 'combo', 'label': '组合'}],
                                window_days=7, min_training_events=1, include_decisions=True,
                                test_start=datetime(2026, 11, 1), as_of=datetime(2026, 11, 2), **kwargs)

    def rows(self):
        rows = []
        start = datetime(2026, 11, 1)
        for event in range(1, 8):
            for pid in (1, 2, 3):
                row = prediction(pid, event, '小单' if pid < 3 else '大双', int(event % 2 == 0))
                row['created_at'] = (start + timedelta(minutes=event * 4)).isoformat(' ')
                row['cutoff_at'] = (start + timedelta(minutes=event * 4 + 2)).isoformat(' ')
                row['settled_at'] = (start + timedelta(minutes=event * 4 + 3)).isoformat(' ')
                row['actual'] = {'combo': '小单' if event % 2 == 0 else '大双'}
                row['hit'] = {'combo': int(row['prediction']['combo'] == row['actual']['combo'])}
                rows.append(row)
        return rows

    def test_changing_future_outcomes_does_not_change_earlier_decisions(self):
        rows = self.rows()
        first = self.replay(rows)
        changed = deepcopy(rows)
        for row in changed:
            if int(row['event_key']) >= 6:
                row['actual'] = {'combo': '小双'}
                row['hit'] = {'combo': 0}
        second = self.replay(changed)
        left = [r for r in first['decisions'] if int(r['event_key']) < 6]
        right = [r for r in second['decisions'] if int(r['event_key']) < 6]
        self.assertEqual(left, right)
        self.assertTrue(left)

    def test_delayed_settlement_is_not_available_for_training(self):
        rows = self.rows()
        for row in rows:
            if row['event_key'] == '1':
                row['settled_at'] = '2026-11-01 12:00:00'
        result = self.replay(rows)
        decisions = [r for r in result['decisions'] if r['event_key'] == '2']
        self.assertTrue(decisions)
        self.assertTrue(all(r['training_events'] == 0 and r['status'] == 'warmup' for r in decisions))

    def test_late_predictions_do_not_enter_votes(self):
        rows = self.rows()
        late = prediction(99, 3, '小双')
        late.update(created_at='2026-11-01 00:15:00', cutoff_at='2026-11-01 00:14:00', settled_at='2026-11-01 00:16:00')
        result = self.replay(rows + [late])
        self.assertEqual(result['excluded']['late_prediction'], 1)
        self.assertTrue(all(99 not in r['voters'] for r in result['decisions']))

    def test_all_methods_are_evaluated_on_chronological_predictions(self):
        result = self.replay(self.rows())
        methods = result['fields']['combo']['methods']
        self.assertEqual(set(methods), {'majority', 'quality', 'diversified'})
        self.assertEqual(methods['majority']['total'], 6)
        self.assertAlmostEqual(methods['majority']['baseline_rate'], 26.9)


if __name__ == '__main__':
    unittest.main()
