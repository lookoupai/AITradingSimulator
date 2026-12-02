"""SQLite space reclamation during the Beijing PC28 draw break."""
import sqlite3
import time
from contextlib import closing
from datetime import timedelta

from utils.timezone import get_current_beijing_time


def compaction_space(conn):
    page_size = conn.execute('PRAGMA page_size').fetchone()[0]
    pages = conn.execute('PRAGMA page_count').fetchone()[0]
    free_pages = conn.execute('PRAGMA freelist_count').fetchone()[0]
    free_bytes = free_pages * page_size
    fraction = free_pages / max(1, pages)
    return {'pages': pages, 'free_pages': free_pages, 'free_bytes': free_bytes,
            'free_fraction': fraction, 'eligible': free_bytes >= 64 * 1024**2 and fraction >= 0.10}


def compaction_window(now):
    start = now.replace(hour=19, minute=0, second=0, microsecond=0)
    return start, start + timedelta(minutes=30)


def run_scheduled_compaction(db):
    now = get_current_beijing_time()
    start, end = compaction_window(now)
    if not start <= now < end:
        return {'status': 'outside_window'}
    day = now.date().isoformat()
    with closing(db.get_connection()) as conn:
        # A committed reservation survives restarts and serializes competing app workers.
        with conn:
            claimed = conn.execute("""
                INSERT INTO scheduler_state (name, owner_id) VALUES ('sqlite-compaction', ?)
                ON CONFLICT(name) DO UPDATE SET owner_id=excluded.owner_id, heartbeat_at=CURRENT_TIMESTAMP
                WHERE scheduler_state.owner_id < excluded.owner_id
            """, (day,)).rowcount
        if not claimed:
            return {'status': 'already_checked'}
        space = compaction_space(conn)
        if not space['eligible']:
            return {'status': 'below_threshold', **space}

        def outside_window():
            return not start <= get_current_beijing_time() < end

        while not outside_window():
            conn.set_progress_handler(outside_window, 10000)
            try:
                conn.execute('VACUUM')
                return {'status': 'compacted', **space}
            except sqlite3.OperationalError as exc:
                if outside_window():
                    return {'status': 'window_closed', **space}
                if str(exc) not in ('database is locked', 'database table is locked', 'database is busy'):
                    raise
            finally:
                conn.set_progress_handler(None, 0)
            # Retain today's reservation while waiting for another writer to finish.
            time.sleep(min(60, max(0, (end - get_current_beijing_time()).total_seconds())))
        return {'status': 'window_closed', **space}
