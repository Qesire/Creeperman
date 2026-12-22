"""Incrementally project publisher receipts onto a fixed B and rule release.

The cache holds discovery and lookup results only. Its entries are never
settlement receipts. A changed source, catalogue, parser, or B invalidates
exactly the affected key. Omit prior A from the projection: A is mutable
and must still be checked when the authoritative writer awards each tuple.
"""
from __future__ import annotations

from collections import Counter
from contextlib import closing
import hashlib
from pathlib import Path
import sqlite3

from . import directory_bot, publisher_directories as pd
from .common import decode, digest, fingerprint, mkdir, require, wire

SCHEMA = "d140.publisher.projection.v1"


class Projection:
    def __init__(self, path, baseline, *, years, catalog=None):
        self.catalog = catalog
        self.index = baseline
        self.identity = fingerprint(dict(schema=SCHEMA, years={str(y): digest(s) for y, s in years.items()},
                                         catalog=fingerprint(catalog)))
        self.versions = {recipe: directory_bot.implementation(recipe) for recipe in ("pastinter-v1", "scout-v1")}
        path = Path(path)
        mkdir(path.parent)
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("CREATE TABLE IF NOT EXISTS pages (id TEXT PRIMARY KEY, payload BLOB, digest TEXT)")
        self.stats = Counter()

    def close(self):
        self.db.close()

    def _key(self, url, sha256):
        recipe = "pastinter-v1" if url.startswith(pd.PRINT + "/") else "scout-v1"
        return fingerprint([self.identity, self.versions[recipe], url, digest(sha256)])

    def _load(self, key):
        item = self.db.execute("SELECT payload,digest FROM pages WHERE id=?", (key,)).fetchone()
        if not item:
            return None
        value = decode(item[0])
        require(value["key"] == key and fingerprint(value) == item[1], "damaged publisher projection")
        return value

    def reuse(self, url, sha256, key):
        """Lookup for the compiler after it has verified the original bytes."""
        require(self._key(url, sha256) == key, "different publisher release or input")
        value = self._load(key)
        require(value is not None, "missing publisher projection")
        return value["outside"]

    def project(self, url, sha256, raw):
        require(hashlib.sha256(raw).hexdigest() == sha256, "changed publisher original")
        key = self._key(url, sha256)
        saved = self._load(key)
        if saved is not None:
            self.stats["hits"] += 1
            return saved
        task = dict(source_url=url, input=dict(sha256=sha256))
        keys, outside, flags = [], [], {}
        for entry in pd.entries(url, raw, catalog=self.catalog):
            pd.spec(task, entry)
            y, host = entry["year"], entry["selector"]["hostname"]
            keys.append([y, host])
            if (y, host) not in flags:
                flags[y, host] = not self.index.contains(y, host)
            if flags[y, host]:
                outside.append(entry)
        value = dict(key=key, keys=keys, outside=outside)
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO pages VALUES(?,?,?)", (key, wire(value), fingerprint(value)))
            require(self._load(key) == value, "inconsistent publisher parser")
        self.stats["parsed"] += 1
        return value


def select(rows, *, prior, settled=(), prefer=(), integrity=None, reserved=()):
    """Chronological first credit for scheduling, stable attribution for delivery.

    Yield is counted once per real key regardless of the number of queries
    containing a page. Prefer a retained detail page for evidence if present.
    """
    seen, listed, credits, unique, delivery = set(), {}, {}, set(), {}
    settled = set(settled)
    reserved = set(reserved)
    excluded = {}
    counts = Counter()
    for issued, receipt, projected in sorted(rows, key=lambda v: (v[0], v[1]["url"])):
        url = receipt["url"]
        require(url not in credits, "duplicate publisher page")
        counts["pages"] += 1
        counts["entries"] += len(projected["keys"])
        counts["no_entry_pages"] += int(not projected["keys"])
        unique.update(map(tuple, projected["keys"]))
        units = 0
        for e in projected["outside"]:
            key = e["year"], e["selector"]["hostname"]
            require(e["witness"]["source_url"] == url and e["witness"]["input_sha256"] == receipt["sha256"],
                    "foreign publisher binding")
            if integrity is not None:
                from .publisher_integrity import classify
                reason = classify(integrity, *key)
                if reason is not None:
                    require(reason == "unrecognized_terminal_tld", "invalid publisher hostname")
                    require(key not in settled, "published hostname contradicts frozen rules")
                    excluded.setdefault(key, (reason, projected["key"]))
                    if key not in reserved:
                        continue
            if key not in seen and key not in prior and key not in excluded:
                units += 1
            seen.add(key)
            if key not in settled and key not in prior:
                rank = (url not in prefer, "/url/" not in url, url)
                if key not in listed or rank < listed[key]:
                    listed[key] = rank
                    delivery[key] = (receipt, e, projected["key"])
        credits[url] = dict(sha256=receipt["sha256"], units=units)
    if integrity is not None:
        counts["excluded_hosts"] = len(excluded)
    return dict(**({"exclusions": [[y, name, *excluded[y, name]] for y, name in sorted(excluded)]}
                   if integrity is not None else {}), counts=dict(counts, unique=len(unique), b_outer=len(seen), prior_hits=len(seen & prior),
                            covered=len(seen & settled), pending=len(delivery)),
                credits=credits, entries=[delivery[k] for k in sorted(delivery)])


def project_all(path, index, *, years, catalog, inputs, prior, settled=(), prefer=()):
    """Consume input iterators lazily. No write transaction spans parsing or index I/O."""
    with closing(Projection(path, index, years=years, catalog=catalog)) as cache:
        def pages():
            for at, receipt, raw in inputs:
                yield at, receipt, cache.project(receipt["url"], receipt["sha256"], raw)
        result = select(pages(), prior=prior, settled=settled, prefer=prefer)
        return dict(result, performance=dict(cache.stats), projection=cache.identity)
