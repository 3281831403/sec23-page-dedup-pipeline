"""Run summary.

The summary is the only thing most operators look at, so it stays small and
flat: the batch counters, the work meters, the table and store sizes, the
agreement count and a digest of the answers.  Every value is a function of
the batch and nothing else — there is no clock reading here — so the same
run always summarises to the same mapping.
"""

from __future__ import annotations

import hashlib

from .index import EXTRA

FIELDS = (
    "rows_seen", "accepted", "rejected",
    "queries_seen", "queries_answered", "queries_rejected",
    "correct", "accuracy",
    "ingest_ops", "index_ops", "query_ops", "index_reads",
    "cache_hits", "cache_misses",
    "entries", "cache_entries",
    "digest",
)

COUNTERS = (
    "rows_seen", "accepted", "rejected",
    "queries_seen", "queries_answered", "queries_rejected",
    "correct",
    "ingest_ops", "index_ops", "query_ops", "index_reads",
    "cache_hits", "cache_misses",
    "entries", "cache_entries",
)


def build(hits, truth=None, metrics=None, entries=0, cache_entries=0, state_bytes=0):
    """Collect the counters for a run."""
    metrics = metrics or {}
    truth = truth or {}
    digest = hashlib.sha256(
        "".join(hit["qid"] for hit in hits).encode("utf-8")
    ).hexdigest()
    correct = 0
    seen = 0
    for hit in hits:
        wanted = truth.get(hit["qid"])
        if wanted is None:
            continue
        seen += 1
        if (
            int(hit["count"]) == int(wanted[0])
            and list(hit["top"]) == list(wanted[1])
            and hit[EXTRA] == wanted[2]
        ):
            correct += 1
    return {
        "rows_seen": int(metrics.get("rows_seen", 0)),
        "accepted": int(metrics.get("accepted", 0)),
        "rejected": int(metrics.get("rejected", 0)),
        "queries_seen": int(metrics.get("queries_seen", 0)),
        "queries_answered": len(hits),
        "queries_rejected": int(metrics.get("queries_rejected", 0)),
        "correct": correct,
        "accuracy": (float(correct) / seen if seen else 0.0),
        "ingest_ops": int(metrics.get("ingest_ops", 0)),
        "index_ops": int(metrics.get("index_ops", 0)),
        "query_ops": int(metrics.get("query_ops", 0)),
        "index_reads": int(metrics.get("index_reads", 0)),
        "cache_hits": int(metrics.get("cache_hits", 0)),
        "cache_misses": int(metrics.get("cache_misses", 0)),
        "entries": int(entries),
        "cache_entries": int(cache_entries),
        "digest": digest,
        "bytes": int(state_bytes),
        "version": 1,
    }
