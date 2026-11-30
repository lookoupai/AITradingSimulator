from datetime import datetime, timezone
import os
import unittest
from unittest.mock import patch
import importlib.util
import sqlite3
import tempfile
from pathlib import Path

from services.pc28_trusted_draw import accepted_draws, target_issue
from database import Database
from services.pc28_service import PC28Service


def row(issue, clock, result=None):
    return {
        'issue_no': str(issue), 'open_time': f'2026-11-30T{clock}Z',
        'result_number': result if result is not None else issue % 28,
    }


class TrustedDrawTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 11, 30, 3, 20, tzinfo=timezone.utc)

    def test_unrelated_numerically_higher_issue_cannot_advance_head(self):
        anchor = row(3512593, '03:03:00', 15)
        candidates = [row(9000099, '03:05:00', 21), row(3512594, '03:06:30', 19)]
        other = [row(3512593, '03:03:00', 15), row(3512594, '03:06:30', 19)]
        accepted, head = accepted_draws(anchor, candidates, other, now=self.now)
        self.assertEqual([d['issue_no'] for d in accepted], ['3512594', '3512593'])
        self.assertEqual(head.issue, 3512594)

    def test_gap_must_be_bridged_by_every_intermediate_draw(self):
        anchor = row(100, '03:00:00')
        candidates = [row(101, '03:03:30'), row(103, '03:08:30'), row(104, '03:12:00')]
        other = [row(103, '03:08:30'), row(104, '03:12:00')]
        accepted, head = accepted_draws(anchor, candidates, other, now=self.now)
        self.assertEqual([d['issue_no'] for d in accepted], ['101', '100'])
        self.assertEqual(head.issue, 101)

    def test_confirmed_pair_bridges_only_a_physically_possible_gap(self):
        anchor = row(100, '03:00:00')
        candidates = [row(103, '03:10:30'), row(104, '03:14:00')]
        other = [row(103, '03:10:30'), row(104, '03:14:00')]
        accepted, head = accepted_draws(anchor, candidates, other, now=self.now)
        self.assertEqual([d['issue_no'] for d in accepted], ['104', '103', '100'])
        self.assertEqual(head.issue, 104)

    def test_bootstrap_needs_a_matching_contiguous_pair(self):
        candidates = [row(100, '03:00:00'), row(101, '03:03:30'), row(102, '03:07:00')]
        other = [row(101, '03:03:30'), row(102, '03:07:00')]
        accepted, head = accepted_draws(None, candidates, other, now=self.now)
        self.assertEqual([d['issue_no'] for d in accepted], ['102', '101', '100'])
        self.assertEqual(head.issue, 102)

    def test_result_disagreement_blocks_bootstrap(self):
        candidates = [row(100, '03:00:00'), row(101, '03:03:30')]
        other = [row(100, '03:00:00'), row(101, '03:03:30', 24)]
        accepted, head = accepted_draws(None, candidates, other, now=self.now)
        self.assertEqual(accepted, [])
        self.assertIsNone(head)

    def test_database_bootstrap_persists_only_the_verified_current_chain(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / 'pc28.db')
            with sqlite3.connect(path) as conn:
                conn.executescript("""
                    CREATE TABLE lottery_draws (
                        id INTEGER PRIMARY KEY, lottery_type TEXT NOT NULL, issue_no TEXT NOT NULL,
                        draw_date TEXT, draw_time TEXT, open_time TEXT, result_number INTEGER NOT NULL,
                        result_number_text TEXT NOT NULL, big_small TEXT NOT NULL, odd_even TEXT NOT NULL,
                        combo TEXT NOT NULL, source_payload TEXT,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        UNIQUE(lottery_type, issue_no)
                    );
                    CREATE TABLE pc28_trusted_draw (
                        singleton INTEGER PRIMARY KEY CHECK(singleton=1), issue_no TEXT NOT NULL,
                        open_time TEXT NOT NULL, result_number INTEGER NOT NULL, source TEXT NOT NULL,
                        verified_at TEXT NOT NULL
                    );
                """)
            db = Database(path)
            candidates = [
                {**row(3512593, '03:03:00', 15), 'result_number_text': '15', 'big_small': '小',
                 'odd_even': '单', 'combo': '小单'},
                {**row(9000099, '03:05:00', 21), 'result_number_text': '21', 'big_small': '大',
                 'odd_even': '单', 'combo': '大单'},
                {**row(3512594, '03:06:30', 19), 'result_number_text': '19', 'big_small': '大',
                 'odd_even': '单', 'combo': '大单'},
            ]
            other = [candidates[0], candidates[2]]
            service = PC28Service(base_url='https://example.test', recent_source_order=('official',))
            service.trusted_execution_enabled = True
            with (
                patch.object(service, '_fetch_jnd_recent_draws', return_value=other),
                patch.object(service, '_fetch_feiji_recent_draws', side_effect=AssertionError('unexpected fallback')),
            ):
                saved = service.accept_recent_draws(
                    db, candidates, source='official', now=self.now,
                )
            self.assertEqual([item['issue_no'] for item in saved], ['3512594', '3512593'])
            self.assertEqual(saved[0]['combo'], '大单')
            self.assertEqual(db.get_pc28_trusted_draw()['issue_no'], '3512594')
            with sqlite3.connect(path) as conn:
                issues = [row[0] for row in conn.execute(
                    "SELECT issue_no FROM lottery_draws ORDER BY CAST(issue_no AS INTEGER) DESC"
                )]
            self.assertEqual(issues, ['3512594', '3512593'])
            with patch.dict(os.environ, {'PC28_TRUSTED_SIMULATOR_EXECUTION': '1'}):
                with self.assertRaisesRegex(RuntimeError, 'requires PC28Service'):
                    db.upsert_draws('pc28', [candidates[1]])
            with sqlite3.connect(path) as conn:
                self.assertEqual(conn.execute(
                    "SELECT COUNT(*) FROM lottery_draws WHERE issue_no='9000099'"
                ).fetchone()[0], 0)

    def test_quarantine_tool_requires_apply_and_preserves_exact_rows(self):
        tool_path = Path(__file__).resolve().parents[1] / 'scripts' / 'maintenance' / 'quarantine_pc28_bad_issue.py'
        spec = importlib.util.spec_from_file_location('quarantine_pc28_bad_issue', tool_path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / 'pc28.db')
            with sqlite3.connect(path) as conn:
                conn.executescript("""
                    CREATE TABLE pc28_trusted_draw (
                        singleton INTEGER PRIMARY KEY, issue_no TEXT, open_time TEXT, result_number INTEGER,
                        source TEXT, verified_at TEXT
                    );
                    INSERT INTO pc28_trusted_draw VALUES (1, '3512594', '2026-11-30T03:06:30Z', 19, 'official+jnd', 'now');
                    CREATE TABLE lottery_draws (
                        id INTEGER PRIMARY KEY, lottery_type TEXT, issue_no TEXT, open_time TEXT,
                        result_number INTEGER, source_payload TEXT
                    );
                    INSERT INTO lottery_draws VALUES (1, 'pc28', '9000099', '2026-11-30T03:05:00Z', 21, '{}');
                    CREATE TABLE predictions (
                        id INTEGER PRIMARY KEY, predictor_id INTEGER, lottery_type TEXT, issue_no TEXT, status TEXT
                    );
                    INSERT INTO predictions VALUES (1, 9, 'pc28', '9000100', 'pending');
                """)
            preview = module.plan_quarantine(path, draw_issue='9000099', target_issue='9000100')
            self.assertFalse(preview['apply'])
            with sqlite3.connect(path) as conn:
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM lottery_draws').fetchone()[0], 1)
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM predictions').fetchone()[0], 1)
            result = module.apply_quarantine(path, draw_issue='9000099', target_issue='9000100')
            self.assertEqual(result['quarantined_draw_rows'], 1)
            self.assertEqual(result['quarantined_prediction_rows'], 1)
            with sqlite3.connect(path) as conn:
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM lottery_draws').fetchone()[0], 0)
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM predictions').fetchone()[0], 0)
                self.assertEqual(conn.execute('SELECT COUNT(*) FROM pc28_quarantined_records').fetchone()[0], 2)

    def test_no_negative_or_delayed_target(self):
        anchor = row(101, '03:03:30')
        self.assertEqual(target_issue(anchor, now=datetime(2026, 11, 30, 3, 5, tzinfo=timezone.utc)), '102')
        self.assertEqual(target_issue(anchor, now=datetime(2026, 11, 30, 3, 7, 0, tzinfo=timezone.utc)), '')
        self.assertEqual(target_issue(anchor, now=datetime(2026, 11, 30, 3, 3, 0, tzinfo=timezone.utc)), '')


if __name__ == '__main__':
    unittest.main()
