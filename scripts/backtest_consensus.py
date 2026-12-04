#!/usr/bin/env python3
"""Read-only chronological validation for both consensus pages."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sqlite3
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from database import Database
from services.consensus_validation import build_consensus_validation


class ReadOnlyDatabase(Database):
    def get_connection(self):
        connection = sqlite3.connect(Path(self.db_path).resolve().as_uri() + '?mode=ro', uri=True, timeout=30)
        connection.row_factory = sqlite3.Row
        return connection


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', default='pc28_predictor.db')
    parser.add_argument('--lottery', choices=('pc28', 'jingcai_football'), required=True)
    parser.add_argument('--window-days', type=int, default=30)
    parser.add_argument('--evaluation-days', type=int, default=7)
    parser.add_argument('--user-id', type=int)
    args = parser.parse_args()
    if not 1 <= args.window_days <= 365 or not 1 <= args.evaluation_days <= 90:
        parser.error('训练窗口为 1–365 天，验证窗口为 1–90 天')
    result = build_consensus_validation(ReadOnlyDatabase(args.database), user_id=args.user_id,
                                       lottery_type=args.lottery, window_days=args.window_days,
                                       evaluation_days=args.evaluation_days)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
