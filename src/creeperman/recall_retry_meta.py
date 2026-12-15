"""Bounded, process-local metadata for one scheduled public OCR retry."""
import time as _retry_clock
import hashlib as _retry_hash
import sqlite3 as _retry_sql


class RetryMetadata:
    """Single owner. Only pass validated MDAPI bytes after an OCR HTTP 500.

    The collector still parses the original bytes and verifies the canonical
    public download, size and hash. No OCR body or redirect is stored here.
    """

    def __init__(self, *, wall=_retry_clock.time, clock=_retry_clock.monotonic):
        self.wall, self.clock = wall, clock
        self.entries = {}
        self.raw_bytes = 0
        self.counts = dict(stored=0, hit=0, expired=0, evicted=0, rejected=0)

    def _drop(self, key):
        entry = self.entries.pop(key)
        self.raw_bytes -= len(entry[-1])
        return entry

    def _prune(self):
        now = self.clock()
        for key, entry in list(self.entries.items()):
            if not 0 <= now - entry[0] < 4500:
                self._drop(key)
                self.counts["expired"] += 1

    @staticmethod
    def _key(row):
        return row["id"], row["query_sha256"], row["doc_index"], row.get("series")

    @staticmethod
    def _retry(db, item):
        try:
            result = db.execute(
                "SELECT after_at FROM retry WHERE id=? AND error='HTTP 500' "
                "AND NOT EXISTS(SELECT 1 FROM done WHERE id=?) "
                "AND NOT EXISTS(SELECT 1 FROM control WHERE name='provider_stop')",
                (item, item)).fetchone()
        except _retry_sql.Error:
            return None
        return result[0] if result and type(result[0]) is int else None

    def remember(self, row, raw, db):
        self._prune()
        if type(raw) is not bytes or not 0 < len(raw) <= 262144:
            return False
        key = self._key(row)
        due = self._retry(db, key[0])
        now = self.wall()
        if due is None or not 0 < due - now <= 3600 or key in self.entries:
            return False
        while len(self.entries) >= 128 or self.raw_bytes + len(raw) > 2097152:
            self._drop(next(iter(self.entries)))
            self.counts["evicted"] += 1
        self.entries[key] = (self.clock(), now, due, _retry_hash.sha256(raw).digest(), raw)
        self.raw_bytes += len(raw)
        self.counts["stored"] += 1
        return True

    def has(self, row):
        self._prune()
        return self._key(row) in self.entries

    def take(self, row, db):
        self._prune()
        key = self._key(row)
        if key not in self.entries:
            return None
        _, created, due, digest, raw = self.entries[key]
        now = self.wall()
        if self._retry(db, key[0]) != due or not 0 <= now-created < 4500:
            self._drop(key)
            self.counts["rejected"] += 1
            return None
        if now < due:
            return None
        self._drop(key)
        if _retry_hash.sha256(raw).digest() != digest:
            self.counts["rejected"] += 1
            return None
        self.counts["hit"] += 1
        return raw

    def metrics(self):
        self._prune()
        return dict(self.counts, entries=len(self.entries), raw_bytes=self.raw_bytes)
