"""Validate a settlement on disk before reserving the shared ledger writer.

The temporary database is a disposable projection, never evidence or a second
award ledger. Only the main database is modified when its tables are attached
for the final merge, so the main database's transaction remains authoritative.
"""
from __future__ import annotations

from contextlib import contextmanager
from decimal import Decimal
import hashlib
import json
import math
from pathlib import Path
import sqlite3
import tempfile
import uuid

from .core import YEARS, canonical, host


BATCH_SIZE = 4096
DDL = """
CREATE TABLE keys(
 hostname TEXT NOT NULL,year INTEGER NOT NULL,weight TEXT NOT NULL,
 PRIMARY KEY(hostname,year)) WITHOUT ROWID;
CREATE TABLE records(
 seq INTEGER PRIMARY KEY,hostname TEXT NOT NULL,year INTEGER NOT NULL,
 evidence_id NOT NULL,record TEXT NOT NULL,
 UNIQUE(hostname,year,evidence_id));
"""


def _identity(path):
    value = path.stat()
    return value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns


class SettlementStage:
    """Keep at most one bounded batch of records in Python memory.

Rows with the same (hostname, year, evidence_id) retain the last decision and
the original insertion position, matching the previous ordered Python dict.
The records digest uses key order instead, also matching historical receipts.
"""

    def __init__(self, directory, report_bytes, weights, *, parent=None, batch_size=BATCH_SIZE):
        if type(batch_size) is not int or not 1 <= batch_size <= BATCH_SIZE:
            raise ValueError("settlement staging batch size must be in 1..4096")
        self.directory, self.parent = Path(directory), parent
        self.report_text = report_bytes.decode("utf-8")
        self.report = json.loads(self.report_text)
        self.receipt_sha = hashlib.sha256(report_bytes).hexdigest()
        self.weights, self.batch_size = weights, batch_size
        self.key_count = self.record_count = 0
        self.total = Decimal(0)
        self.temporary = self.db = self.path = None

    def __enter__(self):
        self.temporary = tempfile.TemporaryDirectory(prefix=".settlement-stage-", dir=self.parent)
        self.path = Path(self.temporary.name) / "validated.sqlite"
        try:
            self.db = sqlite3.connect(self.path)
            # This file is rebuilt after any failure and never changes during
            # the main-ledger transaction. It needs no recovery journal.
            self.db.execute("PRAGMA journal_mode=OFF")
            self.db.execute("PRAGMA synchronous=OFF")
            self.db.execute("PRAGMA cache_size=-2048")
            self.db.execute("PRAGMA temp_store=FILE")
            self.db.executescript(DDL)
            self._prepare_keys()
            self._prepare_records()
            missing = self.db.execute("""SELECT 1 FROM keys k WHERE NOT EXISTS
                (SELECT 1 FROM records r WHERE r.hostname=k.hostname AND r.year=k.year) LIMIT 1""").fetchone()
            if missing:
                raise ValueError("every settled key needs its reviewed decision")
            if self.total != Decimal(self.report["local_reviewed_new_eed"]):
                raise ValueError("settled EED mismatch")
            # The main merge groups new keys by weight. Build the ordering on
            # disk now so that query needs no full-source sort under its writer.
            self.db.execute("CREATE INDEX key_weights ON keys(weight)")
            digest = hashlib.sha256()
            for (body,) in self.db.execute("SELECT record FROM records ORDER BY hostname,year,evidence_id"):
                digest.update(body.encode("utf-8"))
            self.records_sha = digest.hexdigest()
            self.record_count = self.db.execute("SELECT count(*) FROM records").fetchone()[0]
            self.db.commit()
            self.db.close()
            self.db = None
            return self
        except BaseException:
            self.close()
            raise

    def __exit__(self, *unused):
        self.close()

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db = None
        if self.temporary is not None:
            self.temporary.cleanup()
            self.temporary = None

    def _flush_keys(self, rows):
        self.db.executemany("INSERT INTO keys VALUES(?,?,?)", rows)

    def _prepare_keys(self):
        rows = []
        for year in YEARS:
            path = self.directory / f"{year}.txt"
            before, digest, count, previous = _identity(path), hashlib.sha256(), 0, None
            with path.open("rb") as stream:
                for raw in stream:
                    digest.update(raw)
                    # Keep the old splitlines semantics without loading an
                    # entire annual file. Settle normally emits one LF per key.
                    for value in raw.decode("ascii").splitlines():
                        h = host(value)
                        if h != value or previous is not None and h <= previous:
                            raise ValueError("settlement identities must be sorted, exact and unique")
                        previous = h
                        weight = self.weights.get(h.rsplit(".", 1)[-1], Decimal(0))
                        rows.append((h, year, str(weight)))
                        self.total += weight
                        count += 1
                        if len(rows) == self.batch_size:
                            self._flush_keys(rows)
                            rows.clear()
            if _identity(path) != before:
                raise ValueError("settlement annual file changed while staging")
            if digest.hexdigest() != self.report["files"][str(year)]:
                raise ValueError("settlement output hash mismatch")
            if count != self.report["new_by_year"][str(year)]:
                raise ValueError("settlement annual count mismatch")
            self.key_count += count
        if rows:
            self._flush_keys(rows)

    def _flush_records(self, rows):
        self.db.executemany("""INSERT INTO records(hostname,year,evidence_id,record) VALUES(?,?,?,?)
            ON CONFLICT(hostname,year,evidence_id) DO UPDATE SET record=excluded.record""", rows)

    def _prepare_records(self):
        path = self.directory / "reviewed_decisions.jsonl"
        before, digest, rows = _identity(path), hashlib.sha256(), []
        authority = self.report["authority"]
        with path.open("rb") as stream:
            for raw in stream:
                digest.update(raw)
                if not raw.strip():
                    continue
                record = json.loads(raw.decode("utf-8"))
                if (record.get("validation_status") != "verified_web_year"
                        or record.get("authority") != authority["id"]
                        or record.get("rule_version") != self.report["rule_version"]
                        or not record.get("reviewer") or not record.get("reason") or not record.get("evidence_id")):
                    raise ValueError("unreviewed or mismatched settlement decision")
                h, year, evidence = record["hostname"], record["year"], record["evidence_id"]
                if (not isinstance(h, str) or type(year) is not int
                        or not isinstance(evidence, (str, int, float))
                        or isinstance(evidence, float) and not math.isfinite(evidence)):
                    raise ValueError("invalid settlement decision identity")
                rows.append((h, year, evidence, canonical(record).decode("utf-8")))
                if len(rows) == self.batch_size:
                    self._flush_records(rows)
                    rows.clear()
        if rows:
            self._flush_records(rows)
        if _identity(path) != before:
            raise ValueError("settlement decisions changed while staging")
        # The previous dict sort rejected unlike evidence-id types for one key;
        # do not silently choose SQLite's different mixed-type ordering.
        mixed = self.db.execute("""SELECT 1 FROM records GROUP BY hostname,year
            HAVING min(typeof(evidence_id)='text') <> max(typeof(evidence_id)='text') LIMIT 1""").fetchone()
        if mixed:
            raise ValueError("settlement evidence identifiers have incompatible types")
        self.reviewed_sha = digest.hexdigest()

    @property
    def retained(self):
        return self.report_text, self.reviewed_sha, self.records_sha

    @contextmanager
    def attached(self, db):
        # Some existing connections do not enable SQLite URI filenames. Attach
        # this private path normally; all merge statements only read its tables.
        alias = "settlement_stage_" + uuid.uuid4().hex
        db.execute(f"ATTACH DATABASE ? AS {alias}", (str(self.path),))
        try:
            db.execute(f"PRAGMA {alias}.cache_size=-2048")
            yield alias
        finally:
            db.execute(f"DETACH DATABASE {alias}")
