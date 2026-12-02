"""Inspect reclaimable SQLite space and optionally compact during a maintenance window."""
import argparse
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from services.database_compaction import compaction_space


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('database', type=Path)
    parser.add_argument('--apply', action='store_true', help='compact at 64 MiB and 10% free pages or more')
    args = parser.parse_args()
    uri = args.database.resolve().as_uri() + ('?mode=rw' if args.apply else '?mode=ro')
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        space = compaction_space(conn)
        print(f"Free pages: {space['free_pages']}/{space['pages']} ({space['free_fraction']:.1%}), "
              f"{space['free_bytes'] / 1024**2:.1f} MiB; eligible={space['eligible']}")
        if args.apply and space['eligible']:
            conn.execute('VACUUM')
            print('Compaction completed.')


if __name__ == '__main__':
    main()
