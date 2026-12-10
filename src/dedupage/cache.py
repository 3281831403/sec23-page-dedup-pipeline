"""Bounded store for assembled answers.

The key of an entry is the full ``(family, value)`` pair: the same value
asked under two families is two different questions and is stored twice.
The resident count never exceeds the capacity — a store that is asked to
hold more drops the lowest key, and a store with no room holds nothing.
Because entries are only written from the counter table and the table is
cleared out from under the store whenever new rows land, a stored answer
can never drift from the counters.

Values are handed back exactly as they were stored.
"""

from __future__ import annotations

import json

from .ingest import bump

DEFAULT_CAPACITY = 20
HEADER = b"DED1"


class Cache:
    """A small key/value store with a bounded resident count."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = max(0, int(capacity))
        self._items = {}

    def lookup(self, kind, value, meter=None):
        slot = self._items.get((kind, value))
        if slot is None:
            bump(meter, "cache_misses")
            return None
        bump(meter, "cache_hits")
        return slot["stat"]

    def store(self, kind, value, stat, meter=None):
        key = (kind, value)
        if key not in self._items:
            if self._capacity <= 0:
                return
            while len(self._items) >= self._capacity:
                self._items.pop(min(self._items))
        self._items[key] = {"kind": kind, "stat": stat}

    def peek(self, kind, value):
        slot = self._items.get((kind, value))
        return None if slot is None else slot["stat"]

    def clear(self):
        self._items.clear()

    def entries(self):
        return [
            (kind, value, slot["stat"])
            for (kind, value), slot in sorted(self._items.items())
        ]

    def dump(self, meter=None):
        payload = [
            [kind, value, slot["stat"]]
            for (kind, value), slot in sorted(self._items.items())
        ]
        return HEADER + json.dumps(
            payload, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")
