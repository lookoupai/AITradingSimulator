import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from database import Database
from services import database_compaction as maintenance


class CompactionTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = Database(str(Path(folder.name) / 'test.db'))
        self.db.init_db()

    def test_beijing_window_and_daily_reservation_across_workers(self):
        with patch.object(maintenance, 'get_current_beijing_time') as now:
            for hour, minute in ((18, 59), (19, 30), (23, 0)):
                now.return_value = datetime(2026, 12, 1, hour, minute)
                self.assertEqual(maintenance.run_scheduled_compaction(self.db)['status'], 'outside_window')
            now.return_value = datetime(2026, 12, 1, 19, 0)
            with ThreadPoolExecutor(2) as workers:
                statuses = [r['status'] for r in workers.map(maintenance.run_scheduled_compaction, [self.db] * 2)]
            self.assertCountEqual(statuses, ['below_threshold', 'already_checked'])
            now.return_value = datetime(2026, 12, 2, 19, 29)
            self.assertEqual(maintenance.run_scheduled_compaction(self.db)['status'], 'below_threshold')

    def test_real_compaction_honors_deadline_and_reclaims_space(self):
        with closing(self.db.get_connection()) as conn, conn:
            conn.execute('CREATE TABLE fixture (data BLOB)')
            conn.executemany('INSERT INTO fixture VALUES(zeroblob(?))', [(2**20,)] * 66)
            conn.execute('DELETE FROM fixture WHERE rowid > 1')
            # Keep enough live rows for SQLite to invoke the progress callback.
            conn.executemany('INSERT INTO fixture VALUES(?)', [(b'x',)] * 12000)
        start = datetime(2026, 12, 1, 19, 29, 59)
        end = start.replace(minute=30, second=0)
        from itertools import chain, repeat
        with patch.object(maintenance, 'get_current_beijing_time', side_effect=chain([start, start], repeat(end))):
            self.assertEqual(maintenance.run_scheduled_compaction(self.db)['status'], 'window_closed')
        with patch.object(maintenance, 'get_current_beijing_time', return_value=datetime(2026, 12, 2, 19)):
            self.assertEqual(maintenance.run_scheduled_compaction(self.db)['status'], 'compacted')
        with closing(sqlite3.connect(self.db.db_path)) as conn:
            self.assertFalse(maintenance.compaction_space(conn)['eligible'])
            self.assertEqual(conn.execute('SELECT count(*) FROM fixture').fetchone()[0], 12001)
            self.assertEqual(conn.execute('PRAGMA integrity_check').fetchone()[0], 'ok')
