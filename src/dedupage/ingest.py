"""Intake: split raw rows and raw requests into canonical fields.

Intake is strict on the documented edges: a row is accepted only when every
schema field is present and well formed.  Strings are trimmed and the facet
vocabularies are folded to lower case so that ``"  SITE01 "`` and
``"site01"`` land in the same cell; numbers must be real ``int`` values
(``bool`` is rejected because ``True`` is not a count), and every value must
sit inside its documented range or enumeration.

Work is accounted in abstract units on the meter handed in by the caller:
one unit for the mapping itself and one per schema field processed, so a
fully valid row costs exactly ``len(SCHEMA) + 1`` units.  A refused row is
charged only for the fields reached before the refusal.
"""

from __future__ import annotations

import re

SCHEMA = ("pid", "ts", "site", "bucket", "shard", "kind", "similar")
FAMILIES = ("site", "bucket", "kind", "day")

MAX_K = 5
MAX_PID_LEN = 32
MAX_TOKEN_LEN = 32
TS_MIN = 1
TS_MAX = 4102444800
SIM_MIN = 0
SIM_MAX = 1000

ENUMS = {
    "bucket": ("b0", "b1", "b2", "b3", "b4", "b5", "b6", "b7"),
    "shard": ("s0", "s1", "s2", "s3"),
    "kind": ("html", "pdf", "json", "rss"),
}
ENUM_VALUES = {name: frozenset(values) for name, values in ENUMS.items()}

# Page identifiers and facet tokens are plain ASCII tokens of at most 32
# characters: letters, digits, underscore and dash.  Whitespace and
# punctuation such as ``!`` can never be part of a canonical value.
_TOKEN_RE = re.compile(r"[A-Za-z0-9_-]{1,32}\Z")


class Rejected(ValueError):
    """Raised when a raw row or a raw request cannot be canonicalised."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def _is_plain_int(value):
    """True for real integers; ``bool`` is an int subclass and must not pass."""
    return isinstance(value, int) and not isinstance(value, bool)


def _canonical_pid(value):
    if not isinstance(value, str):
        raise Rejected("pid:not-string")
    pid = value.strip()
    if _TOKEN_RE.match(pid) is None:
        raise Rejected("pid:bad-token")
    # The identifier is the ranking key and keeps its original case.
    return pid


def _canonical_ts(value):
    if not _is_plain_int(value):
        raise Rejected("ts:not-int")
    if not TS_MIN <= value <= TS_MAX:
        raise Rejected("ts:range")
    return value


def _canonical_similar(value):
    if not _is_plain_int(value):
        raise Rejected("similar:not-int")
    if not SIM_MIN <= value <= SIM_MAX:
        raise Rejected("similar:range")
    return value


def _canonical_facet(name, value):
    if not isinstance(value, str):
        raise Rejected("%s:not-string" % name)
    token = value.strip().lower()
    if _TOKEN_RE.match(token) is None:
        raise Rejected("%s:bad-token" % name)
    allowed = ENUM_VALUES.get(name)
    if allowed is not None and token not in allowed:
        raise Rejected("%s:not-enum" % name)
    return token


def normalize_record(raw, meter=None):
    """Split and canonicalise one raw row into the documented names.

    Raises :class:`Rejected` with a machine readable reason when the row is
    outside the contract.  Canonicalisation is the same rule the acceptance
    oracle applies independently: ``pid`` is only trimmed, ``ts`` and
    ``similar`` are bounded integers, and every facet is trimmed and lower
    cased before enum checks.
    """
    bump(meter, "ingest_ops", 1)
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    out = {}
    for name in SCHEMA:
        bump(meter, "ingest_ops")
        if name not in raw:
            raise Rejected("missing:" + name)
        value = raw[name]
        if name == "pid":
            out[name] = _canonical_pid(value)
        elif name == "ts":
            out[name] = _canonical_ts(value)
        elif name == "similar":
            out[name] = _canonical_similar(value)
        else:
            out[name] = _canonical_facet(name, value)
    return out


def normalize_query(raw, meter=None):
    """Validate and canonicalise one raw request.

    A request must carry ``qid``/``field``/``value``/``k``; ``field`` names
    one of the four families, ``k`` is an integer in ``1..MAX_K`` and
    ``value`` is a token shaped like a canonical facet value.  The returned
    mapping uses the canonical (trimmed, lower cased) forms.
    """
    if not isinstance(raw, dict):
        raise Rejected("not-a-mapping")
    for name in ("qid", "field", "value", "k"):
        if name not in raw:
            raise Rejected("missing:" + name)

    qid = raw["qid"]
    if not isinstance(qid, str):
        raise Rejected("qid:not-string")
    qid = qid.strip()
    if not qid:
        raise Rejected("qid:empty")

    field = raw["field"]
    if not isinstance(field, str):
        raise Rejected("field:not-string")
    field = field.strip().lower()
    if field not in FAMILIES:
        raise Rejected("field:unknown")

    value = raw["value"]
    if not isinstance(value, str):
        raise Rejected("value:not-string")
    value = value.strip().lower()
    if _TOKEN_RE.match(value) is None:
        raise Rejected("value:bad-token")

    k = raw["k"]
    if not _is_plain_int(k) or not 1 <= k <= MAX_K:
        raise Rejected("k:range")

    return {"qid": qid, "field": field, "value": value, "k": k}


def ingest_batch(rows, meter=None):
    """Canonicalise every row; return accepted records and refusal notes."""
    accepted = []
    rejected = []
    for position, raw in enumerate(rows):
        try:
            accepted.append(normalize_record(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}


def query_batch(requests, meter=None):
    """Canonicalise every request; return accepted requests and refusals."""
    accepted = []
    rejected = []
    for position, raw in enumerate(requests):
        try:
            accepted.append(normalize_query(raw, meter))
        except Rejected as exc:
            rejected.append({"index": position, "reason": str(exc)})
    return {"accepted": accepted, "rejected": rejected}
