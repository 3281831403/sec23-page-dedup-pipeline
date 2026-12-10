"""Per-key counters for every family the answers are sliced by.

Every canonical record folds into one cell per family: site, bucket, kind
and the derived day bucket.  A cell keeps exactly what an answer needs — the
match count, the lowest-ranked page ids (at most ``TOP``, kept sorted) and
the set of shards the matches were seen on — so the same fingerprint can
never be filed twice and the table stays flat no matter how many rows were
folded in.

Serialisation writes the cells in sorted order as compact JSON with no clock
readings and no row copies: the same set of records always produces the same
bytes, however the rows arrived, and one batch or two makes no difference.

One unit of counter work is charged per record and family.
"""

from __future__ import annotations

import bisect
import json

from .ingest import bump

KINDS = ("site", "bucket", "kind", "day")
TOP = 5
EXTRA = "shards"
HEADER = b"DED1"
DAY_STEP = 86400
DAY_SPAN = 4


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    if kind == "day":
        return "d" + str(int(record["ts"]) // DAY_STEP % DAY_SPAN)
    return record[kind]


class Index:
    """Counters keyed by ``(family, value)``."""

    def __init__(self):
        self._cells = {}
        self.total = 0

    def add(self, record, meter=None):
        self.total += 1
        pid = record["pid"]
        shard = record["shard"]
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._cells.get((kind, value))
            if cell is None:
                cell = [0, [], set()]
                self._cells[(kind, value)] = cell
            cell[0] += 1
            top = cell[1]
            if len(top) < TOP or pid < top[-1]:
                bisect.insort(top, pid)
                del top[TOP:]
            cell[2].add(shard)

    def examine(self, kind, value, meter=None):
        bump(meter, "index_reads")
        cell = self._cells.get((kind, value))
        if cell is None:
            return {"n": 0, "top": [], EXTRA: 0}
        return {"n": cell[0], "top": list(cell[1]), EXTRA: len(cell[2])}

    def entries(self):
        return len(self._cells)

    def keys(self):
        return list(self._cells)

    def cells(self):
        """The cells as sorted plain data, ready to serialise."""
        return [
            [kind, value, cell[0], list(cell[1]), sorted(cell[2])]
            for (kind, value), cell in sorted(self._cells.items())
        ]

    def dump(self, meter=None):
        return HEADER + json.dumps(
            self.cells(), separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        payload = json.loads(data[len(HEADER):].decode("utf-8"))
        instance = cls()
        for kind, value, n, top, shards in payload:
            instance._cells[(kind, value)] = [int(n), list(top), set(shards)]
        instance.total = sum(cell[0] for cell in instance._cells.values()) // len(KINDS)
        return instance
