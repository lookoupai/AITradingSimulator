#!/usr/bin/env python3
"""Archive only explicitly identified invalid PC28 issue rows. Dry-run unless --apply is set."""
from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path
from datetime import datetime, timezone

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from services.pc28_trusted_draw import Draw

TABLE = 'pc28_quarantined_records'


def _rows(conn, issue, target):
    anchor_row = conn.execute('SELECT * FROM pc28_trusted_draw WHERE singleton=1').fetchone()
    if not anchor_row:
        raise ValueError('missing trusted PC28 draw anchor')
    anchor = Draw.parse(dict(anchor_row))
    if not anchor:
        raise ValueError('invalid trusted PC28 draw anchor')
    draw_row = conn.execute(
        "SELECT * FROM lottery_draws WHERE lottery_type='pc28' AND issue_no=?", (issue,),
    ).fetchone()
    if not draw_row:
        raise ValueError(f'PC28 draw issue {issue} is not present')
    bad_draw = Draw.parse(dict(draw_row))
    if not bad_draw or bad_draw.issue <= anchor.issue or bad_draw.opened > anchor.opened:
        raise ValueError('draw issue is not an out-of-sequence past draw relative to the trusted anchor')
    if int(target) <= anchor.issue + 1:
        raise ValueError('prediction target is not outside the current trusted issue window')
    # Legacy databases predate the view that resolves shared prediction evidence.
    has_view = conn.execute("SELECT 1 FROM sqlite_schema WHERE type='view' AND name='prediction_records'").fetchone()
    records = 'prediction_records' if has_view else 'predictions'
    predictions = conn.execute(
        f"SELECT * FROM {records} WHERE lottery_type='pc28' AND issue_no=? AND status='pending'",
        (target,),
    ).fetchall()
    return dict(draw_row), [dict(row) for row in predictions], anchor


def plan_quarantine(db_path: str, *, draw_issue: str, target_issue: str) -> dict:
    with sqlite3.connect(db_path, timeout=10) as conn:
        conn.row_factory = sqlite3.Row
        draw, predictions, anchor = _rows(conn, draw_issue, target_issue)
        return {
            'apply': False,
            'trusted_anchor_issue': anchor.issue,
            'draw_issue': draw_issue,
            'draw_open_time': draw.get('open_time'),
            'target_issue': target_issue,
            'pending_prediction_ids': [int(row['id']) for row in predictions],
            'pending_prediction_count': len(predictions),
            'source_rows_preserved_in_quarantine': True,
            'delivery_jobs_modified': 0,
        }


def apply_quarantine(db_path: str, *, draw_issue: str, target_issue: str) -> dict:
    conn = sqlite3.connect(db_path, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute('BEGIN IMMEDIATE')
        draw, predictions, anchor = _rows(conn, draw_issue, target_issue)
        conn.execute(f'''CREATE TABLE IF NOT EXISTS {TABLE} (
            entity TEXT NOT NULL,
            original_id INTEGER NOT NULL,
            issue_no TEXT NOT NULL,
            reason TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            quarantined_at TEXT NOT NULL,
            PRIMARY KEY(entity, original_id)
        )''')
        stamp = datetime.now(timezone.utc).isoformat()
        quarantine = [{
            'entity': 'lottery_draws', 'id': draw['id'], 'issue_no': draw_issue,
            'reason': 'issue_number_conflicts_with_trusted_open_time',
            'payload': dict(draw),
        }] + [{
            'entity': 'predictions', 'id': row['id'], 'issue_no': target_issue,
            'reason': 'target_issue_is_not_the_current_or_next_trusted_issue',
            'payload': dict(row),
        } for row in predictions]
        conn.executemany(
            f'''INSERT OR IGNORE INTO {TABLE}
                (entity, original_id, issue_no, reason, payload_json, quarantined_at)
                VALUES (:entity, :id, :issue_no, :reason, :payload, :stamp)''',
            [{**row, 'payload': json.dumps(row['payload'], ensure_ascii=False, default=str), 'stamp': stamp}
             for row in quarantine],
        )
        draw_count = conn.execute(
            "DELETE FROM lottery_draws WHERE lottery_type='pc28' AND issue_no=?", (draw_issue,),
        ).rowcount
        prediction_count = conn.execute(
            "DELETE FROM predictions WHERE lottery_type='pc28' AND issue_no=? AND status='pending'",
            (target_issue,),
        ).rowcount
        conn.commit()
        return {
            'apply': True, 'trusted_anchor_issue': anchor.issue,
            'draw_issue': draw_issue, 'quarantined_draw_rows': draw_count,
            'target_issue': target_issue, 'quarantined_prediction_rows': prediction_count,
            'quarantine_table': TABLE,
        }
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', required=True, help='Path to a stopped-service database or isolated test copy')
    parser.add_argument('--draw-issue', required=True)
    parser.add_argument('--target-issue', required=True)
    parser.add_argument('--apply', action='store_true', help='Archive rows and remove them from active queries')
    args = parser.parse_args()
    try:
        result = (
            apply_quarantine(args.db, draw_issue=args.draw_issue, target_issue=args.target_issue)
            if args.apply else plan_quarantine(args.db, draw_issue=args.draw_issue, target_issue=args.target_issue)
        )
    except (ValueError, sqlite3.Error) as exc:
        print(json.dumps({'error': str(exc), 'apply': bool(args.apply)}))
        return 2
    print(json.dumps(result, ensure_ascii=False, sort_keys=True, default=str))
    return 0


if __name__ == '__main__':
    sys.exit(main())
