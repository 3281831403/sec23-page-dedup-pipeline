"""Answering requests from the counters.

Each requested ``(family, value)`` key is resolved at most once per batch:
the first ask reads the counter table (or reuses what the bounded store
kept from an earlier batch), and every later ask for the same key in the
same batch is answered from the batch memo.  Re-sending the same batch
therefore costs less the second time, and a hot set never touches the
counter table twice.

One unit of request work is charged per answer, plus one per key that has
to be read from the counter table.
"""

from __future__ import annotations

from .index import EXTRA
from .ingest import bump


def _resolve(index, cache, field, value, meter):
    stat = cache.lookup(field, value, meter)
    if stat is None:
        stat = index.examine(field, value, meter)
        bump(meter, "query_ops")
        cache.store(field, value, stat, meter)
    return stat


def _hit(query, stat):
    return {
        "qid": query["qid"],
        "count": int(stat["n"]),
        "top": list(stat["top"])[: int(query["k"])],
        EXTRA: stat[EXTRA],
    }


def answer(index, cache, query, meter=None):
    """Answer one canonical request."""
    stat = _resolve(index, cache, query["field"], query["value"], meter)
    bump(meter, "query_ops")
    return _hit(query, stat)


def answer_all(index, cache, requests, meter=None):
    """Answer every request in input order."""
    resolved = {}
    answers = []
    for request in requests:
        key = (request["field"], request["value"])
        stat = cache.lookup(key[0], key[1], meter)
        if stat is None:
            stat = resolved.get(key)
            if stat is None:
                stat = index.examine(key[0], key[1], meter)
                bump(meter, "query_ops")
                resolved[key] = stat
            cache.store(key[0], key[1], stat, meter)
        bump(meter, "query_ops")
        answers.append(_hit(request, stat))
    return answers
