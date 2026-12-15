"""Offline, snapshot-bound examination of a page of recall.sightings.

The caller owns a dedicated local SQLite file and supplies the immutable
baseline/reviewed/weights binding. No cloud writes, admissions or EED totals.
"""
from collections import Counter
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from hashlib import sha256
import json
import re

from .core import ALL, VERSION, YEARS, bit, host
from .recall_evidence import SCHEMA as EVIDENCE_RULES, assess
from .source_review import DEFAULT_TLDS, DEFAULT_TLDS_SHA256

PAGE_LIMIT = 128
RULES = f"recall-local-v1/{VERSION}/{EVIDENCE_RULES}"
_DIGEST = re.compile("[0-9a-f]{64}")
_DDL = (
    """CREATE TABLE IF NOT EXISTS local_meta(
        id INTEGER PRIMARY KEY CHECK(id=1), binding TEXT NOT NULL,
        rules TEXT NOT NULL, tlds_sha256 TEXT NOT NULL)""",
    """CREATE TABLE IF NOT EXISTS local_batches(
        digest TEXT PRIMARY KEY, n INTEGER NOT NULL, next_seq INTEGER NOT NULL
        CHECK(next_seq BETWEEN 1 AND n+1)) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS local_sightings(
        digest TEXT, seq INTEGER, y INTEGER NOT NULL, h TEXT NOT NULL, payload BLOB NOT NULL,
        date TEXT, source_family TEXT, source_url TEXT, locator TEXT, sha256 TEXT,
        action TEXT NOT NULL, risks TEXT NOT NULL, PRIMARY KEY(digest,seq)) WITHOUT ROWID""",
    "CREATE INDEX IF NOT EXISTS local_year_host ON local_sightings(y,h)",
    """CREATE TABLE IF NOT EXISTS local_keys(
        y INTEGER, h TEXT, baseline_mask INTEGER NOT NULL, reviewed_mask INTEGER NOT NULL,
        weight TEXT, membership TEXT NOT NULL, PRIMARY KEY(y,h)) WITHOUT ROWID""",
    # These are source identifiers, not independent attestations. A later
    # crosscheck can join the raw payloads for a single (year, full host).
    """CREATE VIEW IF NOT EXISTS local_support AS
        SELECT y,h,count(*) AS observations,count(DISTINCT source_url) AS source_urls,
               count(DISTINCT sha256) AS artifacts
        FROM local_sightings WHERE y BETWEEN 1996 AND 2001 AND h<>''
        GROUP BY y,h""",
)


@lru_cache(maxsize=1)
def _tlds():
    data = DEFAULT_TLDS.read_bytes()
    if sha256(data).hexdigest() != DEFAULT_TLDS_SHA256:
        raise ValueError("local TLD inventory mismatch")
    return frozenset(s.lower() for s in data.decode("ascii").splitlines()
                     if s and not s.startswith("#"))


def _digest(value):
    if not isinstance(value, str) or not _DIGEST.fullmatch(value):
        raise ValueError("invalid batch digest")


def next_seq(db, digest):
    """One-based resume position, n+1 for a complete batch."""
    _digest(digest)
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='local_batches'").fetchone():
        return 1
    row = db.execute("SELECT next_seq FROM local_batches WHERE digest=?", (digest,)).fetchone()
    return row[0] if row else 1


def _text(*values):
    for value in values:
        if value is not None and value != "":
            if isinstance(value, str):
                return value
            return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _record(payload, y, h):
    record = json.loads(payload)
    if not isinstance(record, dict):
        raise ValueError("expected JSON observation")
    # Reproduce recall_collection.collect, including its two sentinel values.
    raw = record.get("hostname")
    try:
        name = host(raw.removesuffix("."), candidate=False) if isinstance(raw, str) else ""
    except ValueError:
        name = ""
    year = record.get("year")
    if name != h or (year if type(year) is int and year in YEARS else 0) != y:
        raise ValueError("sighting identity differs from payload")
    try:
        action, risks = assess(h, y, record, _tlds())
    except (TypeError, AttributeError):
        # A malformed optional field in a historic observation is reviewable.
        action, risks = "malformed_metadata", ["invalid_evidence_fields"]
    get = record.get
    digest = _text(get("sha256"), get("source_sha256"), get("result_sha256"))
    if digest and not _DIGEST.fullmatch(digest.lower()):
        risks.append("invalid_source_digest")
        digest = None
    return (_text(get("capture_timestamp"), get("field_date"), get("date"), get("year")),
            _text(get("source_family"), get("origin_family")),
            _text(get("source_url"), get("source")),
            _text(get("locator"), get("record_locator")),
            digest.lower() if digest else None, action, json.dumps(risks))


def _key(db, y, h, assess_host, counts):
    if db.execute("SELECT 1 FROM local_keys WHERE y=? AND h=?", (y, h)).fetchone():
        return
    b, a, w = assess_host(y, h)
    if any(type(mask) is not int or not 0 <= mask <= ALL for mask in (b, a)):
        raise ValueError("invalid membership mask")
    if w is None or w == "":
        w = None
        counts["no_weight"] += 1
    else:
        try:
            value = Decimal(w) if isinstance(w, str) else None
        except InvalidOperation:
            value = None
        if value is None or not value.is_finite() or not 0 <= value <= 1:
            raise ValueError("invalid fixed weight")
    flag = bit(y)
    membership = "baseline" if b & flag else "reviewed" if a & flag else "unseen"
    db.execute("INSERT INTO local_keys VALUES(?,?,?,?,?,?)", (y, h, b, a, w, membership))
    counts["new_keys"] += 1
    counts[membership] += 1


def ingest(db, batch, rows, *, assess_host, binding):
    """Commit one continuous page, or roll back everything including its cursor.

    Input rows are (seq, y, h, uncompressed_json_bytes). Replayed prefixes
    must be byte-identical. Counts describe this call, membership counts only
    newly indexed keys. Supply a new file when changing snapshot or rules.
    """
    digest, n = batch
    _digest(digest)
    if type(n) is not int or not 0 <= n < 2**63 - 1 or not isinstance(binding, str) or not binding.strip():
        raise ValueError("invalid batch size or binding")
    if db.in_transaction:
        raise ValueError("local stage requires its own transaction")
    counts = Counter(dict.fromkeys(("inserted", "replayed", "new_keys", "baseline", "reviewed",
                                   "unseen", "no_weight", "undated", "quarantined"), 0))
    db.execute("BEGIN IMMEDIATE")
    try:
        for ddl in _DDL:
            db.execute(ddl)
        expected = (binding, RULES, DEFAULT_TLDS_SHA256)
        db.execute("INSERT OR IGNORE INTO local_meta VALUES(1,?,?,?)", expected)
        if tuple(db.execute("SELECT binding,rules,tlds_sha256 FROM local_meta WHERE id=1").fetchone()) != expected:
            raise ValueError("local snapshot or rule binding changed")
        db.execute("INSERT OR IGNORE INTO local_batches VALUES(?,?,1)", (digest, n))
        size, cursor = db.execute("SELECT n,next_seq FROM local_batches WHERE digest=?", (digest,)).fetchone()
        if n != size:
            raise ValueError("batch size changed")
        previous = None
        for i, (seq, y, h, payload) in enumerate(rows, 1):
            if i > PAGE_LIMIT:
                raise ValueError("page exceeds 128 rows")
            if (type(seq) is not int or not 1 <= seq <= n or seq > cursor
                    or previous is not None and seq != previous + 1):
                raise ValueError("non-contiguous batch sequence")
            if type(y) is not int or not isinstance(h, str) or not isinstance(payload, bytes):
                raise ValueError("invalid sighting fields")
            previous = seq
            if seq < cursor:
                old = db.execute("SELECT y,h,payload FROM local_sightings WHERE digest=? AND seq=?",
                                 (digest, seq)).fetchone()
                if old is None or tuple(old) != (y, h, payload):
                    raise ValueError("conflicting replay")
                counts["replayed"] += 1
                continue
            details = _record(payload, y, h)
            db.execute("INSERT INTO local_sightings VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                       (digest, seq, y, h, payload, *details))
            counts["inserted"] += 1
            quarantined = details[-2] in ("hostname_quarantine", "malformed_metadata")
            if quarantined:
                counts["quarantined"] += 1
            if not y:
                counts["undated"] += 1
            # Key membership is descriptive even for risky forms. Consumers
            # must examine each supporting row's action before promotion.
            elif h:
                _key(db, y, h, assess_host, counts)
            cursor += 1
        db.execute("UPDATE local_batches SET next_seq=? WHERE digest=?", (cursor, digest))
        db.execute("COMMIT")
    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")
        raise
    return dict(digest=digest, n=n, next_seq=cursor, complete=cursor == n + 1, counts=dict(counts))
