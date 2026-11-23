"""Bounded, per-database historical statistics cache with single-flight builds."""
from __future__ import annotations

from collections import OrderedDict
from threading import RLock
import time
from weakref import WeakKeyDictionary


class HistoryCache:
    def __init__(self, max_entries=64):
        self.max_entries = max_entries
        self._entries = OrderedDict()
        self._lock = RLock()
        self._build_locks = [RLock() for _ in range(16)]

    def get_or_build(self, key, build):
        # A bounded set of locks coalesces identical concurrent requests without
        # keeping one lock forever for every user-supplied parameter combination.
        with self._build_locks[hash(key) % len(self._build_locks)]:
            with self._lock:
                entry = self._entries.get(key)
                if entry and time.monotonic() < entry[0]:
                    self._entries.move_to_end(key)
                    return entry[1]
            started = time.monotonic()
            value, ttl = build()
            with self._lock:
                self._entries[key] = (started + max(0.0, ttl), value)
                self._entries.move_to_end(key)
                while len(self._entries) > self.max_entries:
                    self._entries.popitem(last=False)
            return value


_caches = WeakKeyDictionary()
_caches_lock = RLock()


def history_cache_for(db):
    with _caches_lock:
        if db not in _caches:
            _caches[db] = HistoryCache()
        return _caches[db]
