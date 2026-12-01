import json
import unittest
from collections import Counter
from itertools import product
from unittest import mock

from services.machine_prediction import predict_pc28
from services.pc28_probability_models import BAYES_MODELS
from services.pc28_split_roll import settle_leg
from services.profit_simulator import PC28_PROFIT_RULES
from tests.support import fresh_app_harness
from utils.pc28 import COMBO_VALUES, derive_pc28_attributes


class PC28ProbabilityTests(unittest.TestCase):
    def test_dynamic_models_follow_recent_draws_and_validate_triplets(self):
        bad = {'result_number': 8, 'source_payload': '{"number":"9+9+9"}'}
        fresh = {'result_number': 9, 'source_payload': '{"number":"2+2+5"}'}
        older = {'result_number': 20, 'source_payload': '{"number":"7+7+6"}'}
        for key in ('pc28_recent_return_v2', 'pc28_combo_bayes_v2', 'pc28_position_trend_v2'):
            cfg = {'engine_type': 'machine', 'algorithm_key': key, 'profit_rule_id': 'pc28_netdisk'}
            for draw in (fresh, older):
                result, raw, _ = predict_pc28({'recent_draws': [draw] * 65}, cfg)
                self.assertEqual(result['prediction_number'], draw['result_number'])
                debug = json.loads(raw)
                self.assertEqual(debug['algorithm'], key)
                self.assertEqual(debug['usable_draws'], 60 if key == 'pc28_recent_return_v2' else 20)
            if key != 'pc28_combo_bayes_v2':
                with self.assertRaisesRegex(ValueError, '三球'):
                    predict_pc28({'recent_draws': [bad]}, cfg)
        # Four recent rows (weight 2) and eight older rows (weight 1) are tied.
        draws = [bad] + [fresh] * 4 + [older] * 8
        result, raw, _ = predict_pc28({'recent_draws': draws}, {
            'engine_type': 'machine', 'algorithm_key': 'pc28_position_trend_v2'})
        self.assertEqual(json.loads(raw)['selected_digits'], [2, 2, 5])
        self.assertEqual(result['prediction_number'], 9)

    def test_recent_returns_use_active_rule_in_shared_batch(self):
        draws = [{'result_number': 15, 'source_payload': '{"number":"5+5+5"}'}] * 3
        ctx = {'recent_draws': draws, '_pc28_bayes_batch_cache': {}}
        for rule, expected in [('pc28_high', 0.0), ('pc28_netdisk', 3.32)]:
            pred, raw, _ = predict_pc28(ctx, {'engine_type':'machine', 'algorithm_key':'pc28_recent_return_v2',
                                               'profit_rule_id': rule})
            self.assertEqual(pred['prediction_number'], 15)
            self.assertEqual(json.loads(raw)['weighted_net_per_unit']['大单'], expected)

    def test_combo_bayes_window_prior_and_direction(self):
        predictor = {'engine_type': 'machine', 'algorithm_key': 'pc28_combo_bayes_v1', 'history_window': 10}
        draws = [{'result_number': 15}] * 10 + [{'result_number': 13}] * 50
        result, raw, _ = predict_pc28({'recent_draws': draws}, predictor)
        debug = json.loads(raw)
        self.assertEqual(debug['usable_draws'], 10)
        self.assertAlmostEqual(sum(debug['combo_probabilities'].values()), 1)
        self.assertAlmostEqual(result['confidence'], (10 + 200 * .231) / 210)
        self.assertEqual((result['prediction_combo'], result['prediction_number']), ('大单', 15))

    def test_digit_bayes_preserves_slots_repeats_and_skips_missing_or_conflicting_results(self):
        draws = [
            {'result_number': 1, 'source_payload': '{"number":"0+0+1"}'},
            {'result_number': 9, 'source_payload': '{"canada28_num1":9,"canada28_num2":0,"canada28_num3":0}'},
            {'result_number': 6, 'source_payload': '{"number":"0+0+0"}'},
            {'result_number': 14, 'source_payload': '{}'},
        ]
        pred, raw, _ = predict_pc28({'recent_draws': draws}, {'engine_type':'machine', 'algorithm_key':'pc28_digit_bayes_v1'})
        debug = json.loads(raw)
        self.assertEqual((debug['usable_draws'], debug['skipped_draws']), (2, 2))
        sums = Counter()
        for a,b,c in product(range(10), repeat=3):
            sums[a+b+c] += (20 + int(a in (0,9))) * (20 + 2 * int(b == 0)) * (20 + int(c in (0,1)))
        for n, count in sums.items():
            self.assertAlmostEqual(debug['number_probabilities'][str(n)], count / 202**3)
        probs = debug['number_probabilities']
        self.assertEqual(pred['confidence'], max(probs.values()))
        self.assertAlmostEqual(sum(debug['combo_probabilities'].values()), 1)

    def test_no_usable_data_and_batch_cache_keys(self):
        cache = {}
        ctx = {'_pc28_bayes_batch_cache': cache, 'next_issue_no':'111', 'recent_draws':[{}] * 15}
        for key in BAYES_MODELS:
            cfg = {'engine_type':'machine', 'algorithm_key':key, 'history_window':10}
            with mock.patch.dict(BAYES_MODELS, {key: mock.Mock(wraps=BAYES_MODELS[key])}):
                first, raw, _ = predict_pc28(ctx, cfg)
                self.assertTrue(json.loads(raw)['prior_only'])
                self.assertEqual(first['prediction_number'], 14 if key == 'pc28_combo_bayes_v1' else 13)
                predict_pc28(ctx, cfg)
                self.assertEqual(BAYES_MODELS[key].call_count, 1)
                predict_pc28(ctx, dict(cfg, history_window=15))
                predict_pc28(dict(ctx, next_issue_no='112'), cfg)
                self.assertEqual(BAYES_MODELS[key].call_count, 3)

    def test_baseline_distribution(self):
        prediction, raw, _ = predict_pc28({}, {
            'engine_type': 'machine', 'algorithm_key': 'pc28_theoretical_baseline_v1'
        })
        debug = json.loads(raw)
        actual = debug['number_probabilities']
        self.assertEqual(len(actual), 28)
        self.assertAlmostEqual(sum(actual.values()), 1)
        self.assertEqual((actual['0'], actual['13'], actual['14'], actual['27']), (.001, .075, .075, .001))
        self.assertEqual(debug['combo_probabilities'], {'大单': .231, '大双': .269, '小单': .269, '小双': .231})
        self.assertEqual((prediction['prediction_number'], prediction['confidence']), (13, .075))

    def test_every_rule_agrees_with_full_ordered_settlement(self):
        for rule in PC28_PROFIT_RULES:
            with self.subTest(rule=rule):
                prediction, raw, _ = predict_pc28({}, {
                    'engine_type': 'machine', 'algorithm_key': 'pc28_rule_combo_ev_v1', 'profit_rule_id': rule
                })
                scores = json.loads(raw)['combo_scores']
                for combo in COMBO_VALUES:
                    outcomes = Counter()
                    total_return = 0
                    for triplet in product(range(10), repeat=3):
                        leg = settle_leg(profit_rule_id=rule, metric='combo', value=combo, triplet=triplet)
                        outcomes[leg['result_type']] += 1
                        total_return += leg['return_ratio']
                    score = scores[combo]
                    self.assertAlmostEqual(score['expected_net_per_unit'], total_return / 1000 - 1)
                    self.assertEqual(score['paid_hit_probability'], outcomes['hit'] / 1000)
                    self.assertEqual(score['refund_probability'], outcomes['refund'] / 1000)
                    self.assertEqual(score['loss_probability'], outcomes['miss'] / 1000)
                best = max(COMBO_VALUES, key=lambda c: scores[c]['expected_net_per_unit'])
                self.assertEqual(prediction['prediction_combo'], best)
                self.assertEqual(derive_pc28_attributes(prediction['prediction_number'])['combo'], best)

    def test_create_predict_and_settle(self):
        with fresh_app_harness() as harness:
            client, _ = harness.make_client()
            engine = harness.module.prediction_engine
            service = harness.module.pc28_service
            issue = '3500001'
            actual = {'issue_no': issue, **derive_pc28_attributes(13)}
            predictors = []
            for key, rule, number in (
                ('pc28_theoretical_baseline_v1', 'pc28_netdisk', 13),
                ('pc28_rule_combo_ev_v1', 'pc28_high', 15),
                ('pc28_rule_combo_ev_v1', 'pc28_netdisk', 14),
                ('pc28_combo_bayes_v1', 'pc28_netdisk', 14),
                ('pc28_digit_bayes_v1', 'pc28_netdisk', 13),
                ('pc28_recent_return_v2', 'pc28_high', 17),
                ('pc28_combo_bayes_v2', 'pc28_high', 17),
                ('pc28_position_trend_v2', 'pc28_high', 17),
            ):
                create = client.post('/api/predictors', json={
                    'name': key + rule, 'engine_type': 'machine', 'lottery_type': 'pc28',
                    'algorithm_key': key, 'profit_rule_id': rule, 'primary_metric': 'combo',
                    'profit_default_metric': 'combo', 'prediction_targets': ['number', 'combo'],
                })
                self.assertEqual(create.status_code, 200, create.get_json())
                predictor = create.get_json()['predictor']
                self.assertEqual(predictor['algorithm_key'], key)
                draws = [{'result_number': 17, 'source_payload': '{"number":"8+7+2"}'}] if key.endswith('_v2') else []
                with mock.patch.object(service, 'sync_recent_draws', return_value=draws), \
                     mock.patch.object(engine, '_build_context', return_value={'next_issue_no': issue, 'recent_draws': draws}):
                    response = client.post(f"/api/predictors/{predictor['id']}/predict-now")
                self.assertEqual(response.status_code, 200, response.get_json())
                pending = response.get_json()['prediction']
                self.assertEqual((pending['status'], pending['prediction_number']), ('pending', number))
                if key == 'pc28_position_trend_v2':
                    self.assertEqual(pending['prediction_sum_expression'], '8 + 7 + 2 = 17')
                predictors.append((predictor['id'], number))
            harness.db.upsert_draws('pc28', [actual])
            with mock.patch.object(service, 'fetch_recent_draws', return_value=[actual]), \
                 mock.patch.object(service, 'sync_recent_draws', return_value=[actual]):
                engine.settle_pending_predictions()
            for predictor_id, number in predictors:
                settled = harness.db.get_prediction_by_issue(predictor_id, issue)
                self.assertEqual((settled['status'], settled['hit_number']), ('settled', number == 13))
