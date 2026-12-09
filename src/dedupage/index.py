"""Per-family counter table with bounded ranking trails.

The table is the single source of truth for answers.  Every accepted record
contributes to all four families (``site``, ``bucket``, ``kind`` and the
derived ``day`` bucket), so the three facet views and the day view can never
disagree: one canonical record feeds one cell per family.

Each cell keeps the total count, the five smallest page identifiers (the
answer contract only ever asks for ``k <= MAX_K``) and the set of distinct
canonical shards touched by its matches.  Keeping only the five smallest
pids makes the stored state independent of arrival order and keeps the
serialised table a fixed-size envelope as the corpus grows.

One unit of ``index_ops`` is charged per filed family per record (four per
record); a counter read charges one ``index_reads`` unit.  Serialisation is
deterministic: cells are emitted in family order and sorted by value, with
no wall clock or other run dependent reading.
"""

from __future__ import annotations

import json

from .ingest import FAMILIES, bump

TOP = 5
EXTRA = "shards"
HEADER = b"DED1"

_FAMILY_ORDER = {family: index for index, family in enumerate(FAMILIES)}


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    if kind == "day":
        return "d" + str(int(record["ts"]) // 86400 % 4)
    return record[kind]


class Cell:
    """One ``(family, value)`` bucket."""

    __slots__ = ("n", "top", "shards")

    def __init__(self):
        self.n = 0
        # The up-to-TOP smallest pids, always sorted lexicographically.
        self.top = []
        # Canonical shard codes represented in this bucket.
        self.shards = set()


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._cells = {}
        # Compatibility attribute: the fixed table is the compact cell
        # envelope, not a second copy of every row.
        self.records = []
        self.version = 1
        self.total = 0

    def add(self, record, meter=None):
        """Fold one canonical record into every family cell."""
        self.total += 1
        for kind in FAMILIES:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._cells.get((kind, value))
            if cell is None:
                cell = Cell()
                self._cells[(kind, value)] = cell
            cell.n += 1
            cell.shards.add(record["shard"])
            cell.top.append(str(record["pid"]))
            cell.top.sort()
            if len(cell.top) > TOP:
                del cell.top[TOP:]

    def examine(self, kind, value, meter=None):
        """Return the current ``{n, top, shards}`` stat for one key."""
        bump(meter, "index_reads")
        cell = self._cells.get((kind, value))
        if cell is None:
            return {"n": 0, "top": [], "shards": 0}
        return {
            "n": int(cell.n),
            "top": list(cell.top),
            "shards": len(cell.shards),
        }

    def entries(self):
        """Number of live ``(family, value)`` cells."""
        return len(self._cells)

    def keys(self):
        return list(self._cells)

    def ordered_cells(self):
        """Cells in canonical (family order, value) order."""
        return sorted(
            self._cells.items(),
            key=lambda item: (_FAMILY_ORDER[item[0][0]], item[0][1]),
        )

    def payload(self):
        """Deterministic JSON-ready cell rows."""
        return [
            [kind, value, cell.n, list(cell.top), sorted(cell.shards)]
            for (kind, value), cell in self.ordered_cells()
        ]

    def dump(self, meter=None):
        """Compact deterministic serialisation of the counter table."""
        payload = {"version": self.version, "cells": self.payload()}
        return HEADER + json.dumps(
            payload, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")

    @classmethod
    def load(cls, data):
        """Inverse of :meth:`dump` for the compact cell envelope."""
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        rows = payload.get("cells", payload) if isinstance(payload, dict) else payload
        instance = cls()
        for row in rows:
            kind, value, n, top = row[0], row[1], row[2], row[3]
            shards = row[4] if len(row) > 4 else []
            cell = Cell()
            cell.n = int(n)
            cell.top = list(top)[:TOP]
            cell.shards = set(shards)
            instance._cells[(kind, value)] = cell
        return instance
