"""Inspect reclaimable SQLite space and optionally compact during a maintenance window."""
import argparse
import sqlite3
from contextlib import closing
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('database', type=Path)
    parser.add_argument('--apply', action='store_true', help='compact at 64 MiB and 10% free pages or more')
    args = parser.parse_args()
    uri = args.database.resolve().as_uri() + ('?mode=rw' if args.apply else '?mode=ro')
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        page_size = conn.execute('PRAGMA page_size').fetchone()[0]
        pages = conn.execute('PRAGMA page_count').fetchone()[0]
        free_pages = conn.execute('PRAGMA freelist_count').fetchone()[0]
        free_bytes = free_pages * page_size
        fraction = free_pages / max(1, pages)
        eligible = free_bytes >= 64 * 1024**2 and fraction >= 0.10
        print(f'Free pages: {free_pages}/{pages} ({fraction:.1%}), {free_bytes / 1024**2:.1f} MiB; eligible={eligible}')
        if args.apply and eligible:
            conn.execute('VACUUM')
            print('Compaction completed.')


if __name__ == '__main__':
    main()
