"""End to end wiring of intake, counters, store, answers and summary.

The intake is fed one row at a time so a very large batch never has to be
materialised twice, which keeps peak memory flat when a busy hour is
replayed.  Rows that cannot be split are refused and leave nothing behind:
no counters, no bytes, no store entries.  Whenever new rows land the store
is cleared, so no answer can come from counters that have since moved.

``Pipeline()`` builds an empty model; ``ingest`` folds a batch in; ``query``
answers one batch; ``snapshot`` returns the stored state as bytes;
``metrics`` returns the counters; ``report`` summarises the last answers.
``run`` does all of it in one call.
"""

from __future__ import annotations

import json

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"DED1"


class Pipeline:
    """Model state for one corpus."""

    def __init__(self):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index)
        self._meter = {}
        self._answers = []

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        accepted = 0
        rejected = 0
        for raw in rows:
            try:
                record = ingest.normalize_record(raw, self._meter)
            except ingest.Rejected:
                rejected += 1
                continue
            self._index.add(record, self._meter)
            accepted += 1
        ingest.bump(self._meter, "rows_seen", accepted + rejected)
        ingest.bump(self._meter, "accepted", accepted)
        ingest.bump(self._meter, "rejected", rejected)
        if accepted:
            self._cache.clear()
        return {"accepted": accepted, "rejected": rejected}

    def query(self, requests):
        seen = 0
        refused = 0
        canonical = []
        for raw in requests:
            seen += 1
            try:
                canonical.append(ingest.normalize_query(raw))
            except ingest.Rejected:
                refused += 1
        self._answers = query_module.answer_all(
            self._index, self._cache, canonical, self._meter
        )
        ingest.bump(self._meter, "queries_seen", seen)
        ingest.bump(self._meter, "queries_answered", len(self._answers))
        ingest.bump(self._meter, "queries_rejected", refused)
        self._meter["cache_entries"] = len(self._cache.entries())
        return self._answers

    def metrics(self):
        return dict(self._meter)

    def snapshot(self):
        payload = {
            "cells": self._index.cells(),
            "cache": [
                [kind, value, stat]
                for kind, value, stat in self._cache.entries()
            ],
        }
        return HEADER + json.dumps(
            payload, separators=(",", ":"), ensure_ascii=False, sort_keys=True
        ).encode("utf-8")

    def report(self, truth=None):
        return report_module.build(
            self._answers,
            truth,
            self.metrics(),
            entries=self._index.entries(),
            cache_entries=len(self._cache.entries()),
            state_bytes=len(self.snapshot()),
        )


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one corpus."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    return {
        "answers": answers,
        "report": pipe.report(truth),
        "snapshot": snapshot,
        "bytes": len(snapshot),
    }
