#!/usr/bin/env python3
"""Initialize the explicit PC28 trusted-head record using independently matched draw rows."""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path
from datetime import datetime, timezone

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from services.pc28_service import PC28Service


def seed(db_path: str) -> dict:
    if os.getenv('PC28_TRUSTED_SIMULATOR_EXECUTION', '').strip().lower() not in {'1', 'true', 'yes', 'on'}:
        raise ValueError('PC28_TRUSTED_SIMULATOR_EXECUTION must be enabled for an explicit seed run')
    with sqlite3.connect(db_path, timeout=10) as conn:
        conn.execute('''CREATE TABLE IF NOT EXISTS pc28_trusted_draw (
            singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
            issue_no TEXT NOT NULL,
            open_time TEXT NOT NULL,
            result_number INTEGER NOT NULL,
            source TEXT NOT NULL,
            verified_at TEXT NOT NULL
        )''')
        current = conn.execute('SELECT issue_no FROM pc28_trusted_draw WHERE singleton=1').fetchone()
    if current:
        raise ValueError(f'trusted PC28 anchor already exists at issue {current[0]}; use normal refresh instead')
    db = __import__('database').Database(db_path)
    service = PC28Service()
    rows, source = service._fetch_recent_draws_with_source(limit=100)
    accepted = service.accept_recent_draws(
        db, rows, source=source, now=datetime.now(timezone.utc),
    )
    anchor = db.get_pc28_trusted_draw()
    if not anchor:
        raise ValueError('no independently verified contiguous PC28 draw pair; anchor remains unset')
    if not any(str(row.get('issue_no') or '') == str(anchor['issue_no']) for row in accepted):
        raise ValueError('verified head was not present in the accepted draw rows')
    return {
        'issue_no': anchor['issue_no'],
        'open_time': anchor['open_time'],
        'source': anchor['source'],
        'accepted_draw_count': len(accepted),
        'verified_at': anchor['verified_at'],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', required=True, help='Stopped-service database or isolated test database')
    parser.add_argument('--apply', action='store_true', required=True,
                        help='Write the validated anchor and matching draw rows')
    args = parser.parse_args()
    try:
        result = seed(args.db)
    except (ValueError, sqlite3.Error, OSError) as exc:
        print(json.dumps({'error': str(exc)}, ensure_ascii=False))
        return 2
    print(json.dumps({'apply': True, **result}, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
