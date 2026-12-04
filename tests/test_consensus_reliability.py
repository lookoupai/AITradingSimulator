from __future__ import annotations

import copy
import tempfile
import unittest
from types import SimpleNamespace

from database import Database
from services import consensus_analysis_service as consensus
from services.consensus_rules_service import _build_prompt, _build_quality_signals_block
from services import consensus_rules_service as rules_service
from services import consensus_chat_service as chat_service
from unittest.mock import patch
from services.jingcai_football_service import JingcaiFootballService
from tests.support import create_predictor


def prediction(pid, event, value='小单', hit=1, *, lottery='pc28', field='combo', snapshot=None):
    return {
        'id': int(event) * 100 + pid if str(event).isdigit() else pid,
        'predictor_id': pid, 'event_key': str(event), 'issue_no': str(event),
        'run_key': '', 'lottery_type': lottery, 'status': 'settled',
        'created_at': '2026-11-01 00:00:00', 'settled_at': '2026-11-01 00:03:00',
        'prediction': {field: value}, 'hit': {field: hit},
        'actual': {field: value if hit else ('大双' if field == 'combo' else '负')},
        'market_context': snapshot or {}, 'market_snapshot': snapshot or {},
    }


class ConsensusReliabilityTests(unittest.TestCase):
    fields = [{'key': 'combo', 'label': '组合'}]

    def recommendations(self, pending, matches=None, weights=None):
        matches = matches or {}
        ids = sorted({p['predictor_id'] for p in pending})
        return consensus._build_today_recommendations(
            pending_items=pending,
            consensus_by_count=consensus._build_consensus_by_count(matches, self.fields),
            pair_combinations=consensus._build_pair_combinations(matches, ids, self.fields),
            pair_segment_combinations={}, low_hit_signals={},
            predictors_pool=[{'id': p, 'name': str(p)} for p in ids],
            fields=self.fields, predictor_weights=weights or {},
            historical_matches=matches,
        )

    def test_consensus_count_reports_independent_events(self):
        matches = {('', str(e)): [prediction(p, e) for p in range(1, 7)] for e in (1, 2)}
        row = consensus._build_consensus_by_count(matches, self.fields)['combo'][0]
        self.assertEqual(row['total'], 2)
        self.assertEqual(row['hit'], 2)
        self.assertEqual(row['prediction_total'], 12)

    def test_overlapping_pairs_do_not_inflate_sample(self):
        matches = {('', str(e)): [prediction(p, e) for p in range(1, 7)] for e in (1, 2)}
        field = self.recommendations([prediction(p, 3) for p in range(1, 7)], matches)[0]['fields'][0]
        self.assertEqual(field['pair_breakdown']['total_sample'], 2)
        self.assertFalse(field['pair_breakdown']['is_reliable'])

    def test_tied_votes_abstain(self):
        field = self.recommendations([prediction(1, 3), prediction(2, 3, '大双')])[0]['fields'][0]
        self.assertIsNone(field['consensus_value'])
        self.assertEqual(field['decision_status'], 'tied')

    def test_pc28_quality_compares_predictions_to_their_direction_baseline(self):
        items = [prediction(1, e, hit=int(e < 260)) for e in range(1000)]
        stats = consensus._build_per_predictor_stats(items, [{'id': 1, 'name': '小单'}], self.fields)
        weight = consensus._compute_predictor_weights(stats, self.fields, 'pc28')[1]['combo']
        self.assertLess(weight, 0)
        self.assertAlmostEqual(stats[0]['metrics']['combo']['baseline_rate'], 26.9)

    def test_football_without_frozen_odds_has_no_quality_weight(self):
        fields = [{'key': 'spf', 'label': '胜平负'}]
        items = [prediction(1, e, '胜', int(e < 55), lottery='jingcai_football', field='spf') for e in range(100)]
        stats = consensus._build_per_predictor_stats(items, [{'id': 1, 'name': '未知赔率'}], fields)
        weight = consensus._compute_predictor_weights(stats, fields, 'jingcai_football')[1]['spf']
        self.assertEqual(weight, 0)
        self.assertIsNone(stats[0]['metrics']['spf']['baseline_rate'])

    def test_distinct_handicaps_have_distinct_segments(self):
        keys = [consensus._build_rqspf_segment({'rqspf': {'handicap': n}}, '胜')['key'] for n in (-1, -2, -3)]
        self.assertEqual(len(set(keys)), 3)

    def test_later_event_odds_do_not_reclassify_history(self):
        snapshot = {'version': 1, 'spf_odds': {'胜': 2.2, '平': 3.0, '负': 3.1}, 'rqspf': {'handicap': -1}}
        item = prediction(1, 1, '胜', lottery='jingcai_football', field='spf', snapshot=snapshot)
        db = SimpleNamespace(get_lottery_event_map=lambda *a, **k: {
            '1': {'meta_payload': {'spf_odds': {'胜': 1.4, '平': 4.0, '负': 6.0}, 'rqspf': {'handicap': -2}}}
        })
        attached = consensus._attach_jingcai_market_context(db, [item])[0]
        self.assertEqual(attached['market_context']['spf_odds']['胜'], 2.2)
        self.assertEqual(attached['market_context']['rqspf']['handicap'], -1)

    def test_missing_historical_snapshot_is_marked_missing(self):
        item = prediction(1, 1, '胜', lottery='jingcai_football', field='spf')
        db = SimpleNamespace(get_lottery_event_map=lambda *a, **k: {
            '1': {'meta_payload': {'spf_odds': {'胜': 1.4, '平': 4.0, '负': 6.0}}}
        })
        attached = consensus._attach_jingcai_market_context(db, [item])[0]
        self.assertFalse(attached['market_context'].get('spf_odds'))
        self.assertEqual(attached['market_snapshot_source'], 'missing')

    def test_prompt_does_not_force_a_high_confidence_rule(self):
        prompt = _build_prompt(consensus_summary={'lottery_type': 'pc28'}, user_message='')
        self.assertNotIn('至少给出一条 confidence: "high"', prompt)
        self.assertIn('允许没有', prompt)

    def test_unpopular_football_outcome_is_not_automatically_a_negative_signal(self):
        fields = [{'key': 'spf', 'label': '胜平负'}]
        snapshot = {'version': 1, 'spf_odds': {'胜': 8.0, '平': 4.0, '负': 1.4}}
        matches = {('', str(e)): [prediction(p, e, '胜', int(e < 18),
                     lottery='jingcai_football', field='spf', snapshot=snapshot) for p in (1, 2)] for e in range(100)}
        result = consensus._build_low_hit_signals(matches=matches, predictor_ids=[1, 2],
                    predictors_pool=[{'id': 1}, {'id': 2}], fields=fields)
        self.assertEqual(result['spf'], [])

    def test_football_handicap_segments_include_odds_band(self):
        keys = [consensus._build_rqspf_segment({'rqspf': {'handicap': -1, 'odds': {'胜': price}}}, '胜')['key']
                for price in (1.4, 2.0, 4.0)]
        self.assertEqual(len(set(keys)), 3)

    def test_many_predictor_rows_do_not_satisfy_rule_sample_gate(self):
        summary = {'lottery_type': 'jingcai_football', 'predictors': [{'id': 1}],
                   'sample_count': 2, 'settled_item_count': 40}
        with patch.object(rules_service, 'AIPredictor') as client:
            with self.assertRaisesRegex(ValueError, '样本量不足'):
                rules_service.generate_consensus_rules(api_key='test', api_url='https://example.com',
                    model_name='test', api_mode='auto', consensus_summary=summary)
            client.assert_not_called()

    def test_rule_generator_accepts_no_supported_rule(self):
        summary = {'lottery_type': 'pc28', 'predictors': [{'id': 1}],
                   'fields': self.fields, 'sample_count': 300, 'settled_item_count': 300}
        with patch.object(rules_service, 'AIPredictor') as client:
            client.return_value.run_json_task.return_value = {'payload': {'rules': [], 'summary': '暂无已证实优势'}}
            result = rules_service.generate_consensus_rules(api_key='test', api_url='https://example.com',
                    model_name='test', api_mode='auto', consensus_summary=summary)
        self.assertEqual(result['rules'], [])

    def test_ai_cannot_assign_high_confidence_without_evidence(self):
        summary = {'lottery_type': 'pc28', 'predictors': [{'id': 1}, {'id': 2}],
                   'fields': self.fields, 'sample_count': 300, 'settled_item_count': 600}
        proposed = {'id': 'test', 'title': '共识', 'field': 'combo', 'confidence': 'high',
                    'condition_match': {'type': 'pair_agree', 'field': 'combo', 'predictors': [1, 2], 'value': '小单'}}
        with patch.object(rules_service, 'AIPredictor') as client:
            client.return_value.run_json_task.return_value = {'payload': {'rules': [proposed], 'summary': '测试'}}
            result = rules_service.generate_consensus_rules(api_key='test', api_url='https://example.com',
                    model_name='test', api_mode='auto', consensus_summary=summary)
            system = client.return_value.run_json_task.call_args.kwargs['system_prompt']
        self.assertNotEqual(result['rules'][0]['confidence'], 'high')
        self.assertIn('combo', system)

    def test_chat_preserves_abstention_on_tied_predictions(self):
        result = chat_service._build_prediction_consensus([
            {'prediction': {'combo': '小单'}}, {'prediction': {'combo': '大双'}},
        ])
        self.assertIsNone(result['combo']['value'])

    def test_chat_receives_baseline_and_uncertainty(self):
        rows = [{'event_key': '1', 'fields': [{'field': 'combo', 'baseline_rate': 26.9,
                  'ci_lower': 18, 'ci_upper': 35, 'evidence_status': 'no_edge', 'consensus_value': '小单'}]}]
        field = chat_service._compact_today_recommendations(rows)[0]['fields'][0]
        self.assertEqual(field.get('baseline_rate'), 26.9)
        self.assertEqual(field.get('evidence_status'), 'no_edge')

    def test_archive_without_odds_reduces_baseline_coverage(self):
        snapshot = {'version': 1, 'spf_odds': {'胜': 2, '平': 4, '负': 4}}
        fields = [{'key': 'spf', 'label': '胜平负'}]
        stats = consensus._build_per_predictor_stats(
            [prediction(1, i, '胜', 1, lottery='jingcai_football', field='spf', snapshot=snapshot) for i in range(40)],
            [{'id': 1}], fields)
        merged = consensus._merge_per_predictor_with_archive(stats, {1: {'spf': {'total': 400, 'hit': 200}}}, fields)
        self.assertEqual(merged[0]['metrics']['spf']['evidence_status'], 'baseline_missing')
        self.assertEqual(merged[0]['metrics']['spf']['quality_weight'], 0)

    def test_different_handicaps_are_not_counted_as_pair_agreement(self):
        fields = [{'key': 'rqspf', 'label': '让球胜平负'}]
        items = [prediction(pid, 1, '胜', lottery='jingcai_football', field='rqspf',
                            snapshot={'version': 1, 'rqspf': {'handicap': handicap}})
                 for pid, handicap in ((1, -1), (2, -2))]
        result = consensus._build_pair_combinations({('', '1'): items}, [1, 2], fields)
        self.assertEqual(result['rqspf'], [])

    def test_different_handicaps_do_not_produce_a_shared_direction(self):
        fields = [{'key': 'rqspf', 'label': '让球胜平负'}]
        items = [prediction(pid, 1, '胜', lottery='jingcai_football', field='rqspf',
                            snapshot={'version': 1, 'rqspf': {'handicap': handicap}})
                 for pid, handicap in ((1, -1), (2, -2))]
        result = consensus._build_today_recommendations(pending_items=items,consensus_by_count={},
            pair_combinations={},pair_segment_combinations={},low_hit_signals={},
            predictors_pool=[{'id':1},{'id':2}],fields=fields)
        self.assertIsNone(result[0]['fields'][0]['consensus_value'])
        self.assertEqual(result[0]['fields'][0]['decision_status'], 'market_conflict')


class FootballMarketSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.db = Database(self.directory.name + '/test.db')
        self.db.init_db()
        uid = self.db.create_user('snapshot-test', 'hash')
        self.pid = create_predictor(SimpleNamespace(db=self.db), uid, 'jingcai_football')
        self.run = self.db.upsert_prediction_run({
            'predictor_id': self.pid, 'lottery_type': 'jingcai_football', 'run_key': '2026-12-04',
            'requested_targets': ['spf', 'rqspf'], 'status': 'pending',
        })

    def tearDown(self):
        self.directory.cleanup()

    def test_prediction_snapshot_survives_settlement(self):
        service = JingcaiFootballService()
        match = {'event_key': 'match-1', 'match_no': '周五001', 'match_time': '2026-12-04 20:00:00',
                 'spf_odds': {'胜': 2.2, '平': 3.0, '负': 3.1},
                 'rqspf': {'handicap': -1, 'odds': {'胜': 3.0, '平': 3.2, '负': 2.1}}}
        items = service._normalize_prediction_items(
            self.run, {'id': self.pid, 'prediction_targets': ['spf', 'rqspf']}, '2026-12-04',
            [match], [{'event_key': 'match-1', 'predicted_spf': '胜', 'predicted_rqspf': '负'}], '{}',
        )
        self.assertIn('market_snapshot', items[0])
        self.db.upsert_prediction_items(items)
        stored = self.db.get_prediction_run_items(self.run)[0]
        self.assertEqual(stored['market_snapshot']['spf_odds']['胜'], 2.2)
        match['spf_odds']['胜'] = 1.4
        settled = copy.deepcopy(items[0])
        settled.pop('market_snapshot')
        settled.update(status='settled', actual_payload={'spf': '胜'}, hit_payload={'spf': 1})
        self.db.upsert_prediction_items([settled])
        after = self.db.get_prediction_run_items(self.run)[0]
        self.assertEqual(after['market_snapshot'], stored['market_snapshot'])
        settled['market_snapshot'] = {'version': 1, 'spf_odds': {'胜': 1.4}}
        self.db.upsert_prediction_items([settled])
        self.assertEqual(self.db.get_prediction_run_items(self.run)[0]['market_snapshot'], stored['market_snapshot'])

    def test_best_pair_uses_the_current_direction_history(self):
        ids = [create_predictor(SimpleNamespace(db=self.db), 1, 'pc28', name=str(i)) for i in (1, 2)]
        for issue in range(20):
            for pid in ids:
                self.db.upsert_prediction({
                    'predictor_id': pid, 'lottery_type': 'pc28', 'issue_no': str(issue + 1),
                    'prediction_combo': '小单' if issue < 10 else '大单',
                    'actual_combo': '小单', 'hit_combo': int(issue < 10), 'status': 'settled',
                })
        for pid in ids:
            self.db.upsert_prediction({'predictor_id': pid, 'lottery_type': 'pc28', 'issue_no': '21',
                                      'prediction_combo': '大单', 'status': 'pending'})
        result = consensus.build_pc28_best_pair_execution_export(self.db, predictor_ids=ids, field='combo',
                                      min_historical_rate=40, min_historical_sample=5)
        self.assertEqual(result['items'], [])

    def test_unanimity_is_not_exported_as_certain_success(self):
        ids = [create_predictor(SimpleNamespace(db=self.db), 1, 'pc28', name=str(i)) for i in (1, 2)]
        for pid in ids:
            self.db.upsert_prediction({'predictor_id': pid, 'lottery_type': 'pc28', 'issue_no': '21',
                                      'prediction_combo': '小单', 'status': 'pending'})
        result = consensus.build_pc28_consensus_execution_export(self.db, predictor_ids=ids, field='combo')
        signal = result['items'][0]['signals'][0]
        self.assertAlmostEqual(signal['confidence'], .269)
        self.assertEqual(signal['normalized_payload']['confidence_kind'], 'smoothed_historical_frequency')

    def test_settlement_uses_prediction_handicap(self):
        service = JingcaiFootballService()
        match = {'actual_spf': '胜', 'actual_rqspf': '负', 'score_text': '2:0'}
        self.assertIn('market_snapshot', __import__('inspect').signature(service._build_actual_payload).parameters)
        actual = service._build_actual_payload(match, ['spf', 'rqspf'],
            market_snapshot={'version': 1, 'rqspf': {'handicap': -1}})
        self.assertEqual(actual['rqspf'], '胜')


if __name__ == '__main__':
    unittest.main()
