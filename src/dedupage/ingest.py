"""Intake: split raw rows and raw requests into fields, refusing the rest.

A row is kept only when every documented field is present and parses inside
its documented bounds: the page id is a short token, the timestamp is a
positive integer no larger than the documented ceiling, the site is a short
token, the enum fields name a known value after case and padding are folded
away, and the similarity score is an integer inside its range.  Anything
else is refused and leaves no state behind.  Values that survive are stored
in canonical form, so the same page always lands on the same counters no
matter how the collector spelled it.

Requests are checked just as strictly: the four names must be present, the
field must be one of the answerable families, the value must be a token, and
``k`` must be an integer between one and ``MAX_K``.

One unit is charged per field examined; a refused row is charged only for
the fields that had to be read to refuse it.
"""

from __future__ import annotations

import re

SCHEMA = ("pid", "ts", "site", "bucket", "shard", "kind", "similar")
FAMILIES = ("site", "bucket", "kind", "day")

MAX_K = 5
MIN_TS = 1
MAX_TS = 4102444800
NUM_MIN = 0
NUM_MAX = 1000

BUCKETS = ("b0", "b1", "b2", "b3", "b4", "b5", "b6", "b7")
SHARDS = ("s0", "s1", "s2", "s3")
PAGE_KINDS = ("html", "pdf", "json", "rss")
ENUM_VOCAB = {"bucket": BUCKETS, "shard": SHARDS, "kind": PAGE_KINDS}

PID_RE = re.compile(r"[A-Za-z0-9_-]{1,32}")
TOKEN_RE = re.compile(r"[a-z0-9_.-]{1,32}")


class Rejected(ValueError):
    """Raised when a raw row or a raw request cannot be split."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def normalize_record(raw, meter=None):
    """Split one raw row into its documented names, or refuse it."""
    if not isinstance(raw, dict):
        bump(meter, "ingest_ops")
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        out[name] = raw[name]
    pid = out["pid"]
    if not isinstance(pid, str):
        raise Rejected("bad:pid")
    pid = pid.strip()
    if not PID_RE.fullmatch(pid):
        raise Rejected("bad:pid")
    ts = out["ts"]
    if not _is_int(ts) or ts < MIN_TS or ts > MAX_TS:
        raise Rejected("bad:ts")
    site = out["site"]
    if not isinstance(site, str):
        raise Rejected("bad:site")
    site = site.strip().lower()
    if not TOKEN_RE.fullmatch(site):
        raise Rejected("bad:site")
    similar = out["similar"]
    if not _is_int(similar) or similar < NUM_MIN or similar > NUM_MAX:
        raise Rejected("bad:similar")
    record = {"pid": pid, "ts": ts, "site": site, "similar": similar}
    for name in ("bucket", "shard", "kind"):
        value = out[name]
        if not isinstance(value, str):
            raise Rejected("bad:" + name)
        value = value.strip().lower()
        if value not in ENUM_VOCAB[name]:
            raise Rejected("bad:" + name)
        record[name] = value
    return record


def normalize_query(raw, meter=None):
    """Split one raw request into its canonical form, or refuse it."""
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("qid", "field", "value", "k"):
        if name not in raw:
            raise Rejected("missing:" + name)
    qid = raw["qid"]
    if not isinstance(qid, str) or not qid.strip():
        raise Rejected("bad:qid")
    field = raw["field"]
    if not isinstance(field, str):
        raise Rejected("bad:field")
    field = field.strip().lower()
    if field not in FAMILIES:
        raise Rejected("bad:field")
    value = raw["value"]
    if not isinstance(value, str):
        raise Rejected("bad:value")
    value = value.strip().lower()
    if not TOKEN_RE.fullmatch(value):
        raise Rejected("bad:value")
    k = raw["k"]
    if not _is_int(k) or k < 1 or k > MAX_K:
        raise Rejected("bad:k")
    return {"qid": qid.strip(), "field": field, "value": value, "k": k}


def ingest_batch(rows, meter=None):
    """Keep every row that splits, in arrival order."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def query_batch(requests, meter=None):
    """Keep every request that splits, in arrival order."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_query(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
