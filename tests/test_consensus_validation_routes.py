import unittest
from unittest.mock import patch

from tests.support import fresh_app_harness


class ConsensusValidationRouteTests(unittest.TestCase):
    def test_validation_requires_login(self):
        with fresh_app_harness() as harness:
            response = harness.app.test_client().get('/api/consensus/validation?lottery_type=pc28')
            self.assertIn(response.status_code, (302, 401))

    def test_validation_limits_scope_to_current_user(self):
        with fresh_app_harness() as harness:
            client, user = harness.make_client()
            response = client.get('/api/consensus/validation?lottery_type=pc28&window=7')
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.get_json()['scope'], 'user')
            denied = client.get('/api/consensus/validation?lottery_type=pc28&scope=all')
            self.assertEqual(denied.status_code, 403)

    def test_validation_rejects_invalid_evaluation_window(self):
        with fresh_app_harness() as harness:
            client, user = harness.make_client()
            response = client.get('/api/consensus/validation?lottery_type=pc28&evaluation_days=bad')
            self.assertEqual(response.status_code, 400)


if __name__ == '__main__':
    unittest.main()
