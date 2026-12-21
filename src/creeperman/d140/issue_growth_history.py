"""Incremental offline projection of D139 directory review leads.

Reads immutable issue metadata, small download receipts and compressed
observations. Never opens an OCR original, fetches a URL or appends to A.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from datetime import date
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from urllib.parse import quote
import zlib

from ..baseline_index import BaselineIndex
from ..core import YEARS, url_host
from . import issue_growth, periodical_lists
from .common import bind, database, digest, fingerprint, integer, require, save, wire

SCHEMA = "d140.issue-growth-history.v1"
_DDL = """
CREATE TABLE IF NOT EXISTS progress(id INTEGER PRIMARY KEY, cursor INTEGER, anchor TEXT);
INSERT OR IGNORE INTO progress VALUES(1,0,NULL);
CREATE TABLE IF NOT EXISTS counts(name TEXT PRIMARY KEY, n INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS leads(item TEXT PRIMARY KEY, packet BLOB NOT NULL) WITHOUT ROWID;
"""
_KEYS = ("year", "edition", "source_url", "sha256", "date_url", "date_sha256",
         "field_date", "date_locator", "source_file")
_ID = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*")
_TOKEN = re.compile(r"(?i)https?://[a-z0-9.-]+")
_STAMP = re.compile(r"(\d{4})(?:-(\d\d)(?:-(\d\d)(?:T00:00:00(?:\.0+)?Z)?)?)?")


def _receipt(root, item, ext, url, expected):
    path = root / (item + "." + ext + ".json")
    require(not path.is_symlink() and path.stat().st_size <= 65536, "unsafe receipt")
    value = json.loads(path.read_bytes())
    require(value["url"] == url and value["sha256"] == digest(expected), "receipt mismatch")
    return dict(url=url, sha256=expected, bytes=integer(value["bytes"], 1))


def _issue(root, item, meta, size):
    require(_ID.fullmatch(item) and not item.endswith(".") and meta["edition"] == item, "wrong issue id")
    file = meta["source_file"]
    require(re.fullmatch(r"[^/\\\x00-\x1f]+_djvu\.txt", file), "wrong OCR filename")
    metadata = "https://archive.org/metadata/" + item
    source = "https://archive.org/download/" + item + "/" + quote(file, safe="")
    require(meta["source_url"] == source and meta["date_url"] == metadata, "wrong issue location")
    year = integer(meta["year"], 1996, 2001)
    stamp = _STAMP.fullmatch(meta["field_date"])
    require(meta["date_locator"] == "metadata.date" and stamp and int(stamp[1]) == year,
            "wrong publication year")
    # D139 stored mixed precision. YYYY-MM-00 and YYYY-00-00 retain month
    # and year respectively, just as periodical_dates.match does for D140.
    # The source stamp is never rewritten to January 1 or a made-up day.
    precision = "year"
    if stamp[3] and stamp[3] != "00":
        date.fromisoformat(meta["field_date"][:10])
        precision = "day"
    elif stamp[2] and (stamp[2], stamp[3]) != ("00", "00"):
        integer(int(stamp[2]), 1, 12)
        precision = "month"
    print_years = set(re.findall(r"(?<!\d)(?:19|20)\d\d(?!\d)", meta["publication"].splitlines()[0]))
    require(not print_years - {str(year)}, "conflicting publication years")
    md = _receipt(root, item, "meta", metadata, meta["date_sha256"])
    ocr = _receipt(root, item, "ocr", source, meta["sha256"])
    require(md["bytes"] + ocr["bytes"] == size, "receipt size mismatch")
    return dict(item=item, metadata=md, ocr=ocr, publication=meta["publication"],
                publication_year=year, stamp=meta["field_date"], precision=precision,
                date_locator=meta["date_locator"],
                source_file=file)


def _candidate(row, encoded, seq, length):
    # Some v1 collectors preserved an explicit scheme + hostname in the
    # token only. Do not manufacture a path, a root slash or a literal_url.
    raw = row["raw_token"]
    if row.get("role") != "literal_web_address" or row.get("repair") or not _TOKEN.fullmatch(raw):
        return None
    name = row["hostname"]
    if url_host(raw) != name or name.rsplit(".", 1)[-1].encode("ascii") not in periodical_lists._labels():
        return None
    full = row.get("literal_url")
    if full is not None:
        require(isinstance(full, str) and full.startswith(raw) and url_host(full) == name
                and not re.search(r"[\s\x00-\x1f]", full), "different literal URL")
    if not full and row.get("rule") != "literal-publication-v1":
        return None
    offset = integer(row["byte_offset"], 0, length - len(raw))
    require(row["locator"] == f"{row['source_file']}:byte:{offset}", "invalid observation offset")
    context = row.get("context_sha256")
    return dict(hostname=name, raw_token=raw, literal_url=full, byte_offset=offset,
                locator=row["locator"], observation_seq=seq, context_sha256=digest(context) if context else None,
                decompressed_row_sha256=hashlib.sha256(encoded).hexdigest())


def _read(db, root, item, blob, n, checksum, size, counts):
    if not n:
        return None
    meta = json.loads(blob)
    title = meta["publication"].splitlines()[0] if meta.get("publication") else ""
    category = issue_growth.classify(item, title)
    if not category:
        return None
    counts.update(selected_issues=1, observations=n)
    try:
        packet = _issue(root, item, meta, size)
    except (FileNotFoundError, KeyError, TypeError, ValueError):
        counts["unresolved_issue_or_receipt"] += 1
        return None
    receipt = hashlib.sha256()
    candidates, total = {}, 0
    for seq, compressed in db.execute("SELECT seq,data FROM observations WHERE id=? ORDER BY seq", (item,)):
        require(seq == total, "observation order mismatch")
        receipt.update(compressed)
        total += 1
        encoded = zlib.decompress(compressed)
        row = json.loads(encoded)
        require(all(meta[k] == row.get(k) for k in _KEYS), "observation provenance mismatch")
        try:
            candidate = _candidate(row, encoded, seq, packet["ocr"]["bytes"])
        except (KeyError, TypeError, ValueError):
            counts["invalid_reference"] += 1
            continue
        if candidate:
            name = candidate["hostname"]
            if name not in candidates or (candidate["literal_url"] and not candidates[name]["literal_url"]):
                candidates[name] = candidate
    # D139's digest is over the exact sequence of *compressed* observations.
    require(total == n and receipt.hexdigest() == checksum, "old issue receipt mismatch")
    counts.update(verified_issues=1, explicit_locations=len(candidates))
    if candidates:
        return dict(packet, category=category, observation_sha256=checksum,
                    recipe=periodical_lists.RECIPE if category == "rated-sites" else None,
                    candidates=list(candidates.values()))


def advance(cache, ledger, *, limit=8192):
    """Consume one append-only chunk. Only the separate local projection is writable.

    ledger is an offline copy with no uncheckpointed WAL. The receipt directory
    is its parent. Do not point this operation at a live collector.
    """
    integer(limit, 1, 65536)
    path = Path(ledger).resolve(strict=True)
    require(Path(cache).resolve() != path, "separate projection required")
    wal = Path(str(path) + "-wal")
    before = path.stat()
    require(not wal.exists() or wal.stat().st_size == 0, "snapshot must include WAL")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db, \
            database(cache, schema=_DDL, write=True) as dest:
        bind(dest, SCHEMA, [str(path), issue_growth.PREFIX])
        cursor, anchor = dest.execute("SELECT cursor,anchor FROM progress WHERE id=1").fetchone()
        if cursor:
            row = db.execute("SELECT id,sha FROM issues WHERE rowid=?", (cursor,)).fetchone()
            require(row and fingerprint(row) == anchor, "changed issue history")
        target = db.execute("SELECT coalesce(max(rowid),0) FROM issues").fetchone()[0]
        counts = Counter()
        rows = db.execute("""SELECT rowid,id,meta,n,sha,size FROM issues WHERE rowid>?
                             ORDER BY rowid LIMIT ?""", (cursor, limit))
        for pos, item, meta, n, sha, size in rows:
            counts["scanned"] += 1
            packet = _read(db, path.parent, item, meta, n, sha, size, counts)
            if packet:
                dest.execute("INSERT INTO leads VALUES(?,?)", (item, wire(packet)))
            cursor, anchor = pos, fingerprint([item, sha])
        after = path.stat()
        require((before.st_ino, before.st_size, before.st_mtime_ns) ==
                (after.st_ino, after.st_size, after.st_mtime_ns) and (not wal.exists() or not wal.stat().st_size),
                "snapshot changed")
        dest.execute("UPDATE progress SET cursor=?,anchor=? WHERE id=1", (cursor, anchor))
        dest.executemany("INSERT INTO counts VALUES(?,?) ON CONFLICT(name) DO UPDATE SET n=n+excluded.n",
                         counts.items())
    return dict(cursor=cursor, target=target, more=cursor < target, delta=dict(counts))


def worklist(cache, index, prior, *, covered=()):
    """Recheck B/A without rescanning the ledger. Dedupe requests by exact host-year.

    'covered' suppresses existing review keys, not evidence of annual coverage.
    A D139 row is never sufficient for periodical_lists.inspect or direct entry.
    """
    with closing(sqlite3.connect(Path(cache).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        stats = Counter(dict(db.execute("SELECT name,n FROM counts")))
        cursor = db.execute("SELECT cursor FROM progress WHERE id=1").fetchone()[0]
        ready = []
        for packet, in db.execute("SELECT packet FROM leads ORDER BY item"):
            issue = json.loads(packet)
            y = issue["publication_year"]
            pending = []
            for row in issue["candidates"]:
                h = row["hostname"]
                if (y, h) in prior:
                    stats["prior_locations"] += 1
                elif index.contains(y, h):
                    stats["baseline_locations"] += 1
                elif (y, h) in covered:
                    stats["previous_review_locations"] += 1
                else:
                    pending.append(row)
            if pending:
                ready.append(dict(issue, candidates=pending))
    # Prefer complete URLs over older scheme + hostname tokens, even when
    # they come from different issues. Never transfer another edition's row.
    complete = {(i["publication_year"], c["hostname"]) for i in ready
                for c in i["candidates"] if c["literal_url"]}
    seen, plans = set(), []
    for issue in sorted(ready, key=lambda i: (not any(c["literal_url"] for c in i["candidates"]), not i["recipe"],
                        -sum(bool(c["literal_url"]) for c in i["candidates"]),
                        -len(i["candidates"]), i["ocr"]["bytes"], i["item"])):
        year = issue["publication_year"]
        goals = []
        for row in issue["candidates"]:
            key = year, row["hostname"]
            if key in seen or (not row["literal_url"] and key in complete):
                stats["duplicate_locations"] += 1
                continue
            seen.add(key)
            stats["literal_urls" if row["literal_url"] else "scheme_host_tokens"] += 1
            goals.append(row)
        if goals:
            identifier = fingerprint([SCHEMA, issue["metadata"]["sha256"], issue["ocr"]["sha256"],
                                      issue["observation_sha256"]])
            plans.append(dict(issue, candidates=goals, ticket=identifier,
                              needs="authenticated_issue_and_layout_review", eligible_for_annual=False))
    stats.update(review_issues=len(plans), exact_host_years=len(seen))
    return dict(schema=SCHEMA, cursor=cursor, stats=dict(stats), issues=plans,
                purpose="Review only. Publication year is a search hypothesis. No settlement or HTTP request.")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("ledger", "cache", "review", "baseline-cache", "output"):
        p.add_argument("--" + key, type=Path, required=True)
    p.add_argument("--covered", type=Path)
    p.add_argument("--limit", type=int, default=8192)
    args = p.parse_args(argv)
    inputs = {q.resolve() for q in (args.ledger, args.review, args.covered) if q}
    require(len({args.cache.resolve(), args.output.resolve()} - inputs) == 2, "separate outputs required")
    config = json.loads(args.review.read_bytes())
    root = args.review.parent
    audit = json.loads((root / config["audit"]).read_bytes())
    years = {v["year"]: v for v in audit["years"]}
    hashes = {str(y): digest(years[y]["sha256"]) for y in YEARS}
    pointer = json.loads((root / config["reviewed_pointer"]).read_bytes())
    raw = (root / pointer["ledger"]).read_bytes()
    require(hashlib.sha256(raw).hexdigest() == pointer["sha256"], "wrong prior snapshot")
    prior = {(r["year"], r["hostname"]) for r in map(json.loads, raw.splitlines())}
    covered = set()
    if args.covered:
        old = json.loads(args.covered.read_bytes())
        require(old["schema"] == "d140.periodical-review-targets.v1" and old["b_sha256"] == hashes,
                "incompatible review inventory")
        covered.update((i["year"], r["hostname"]) for i in old["issues"] for r in i["candidates"])
    while advance(args.cache, args.ledger, limit=args.limit)["more"]:
        pass
    with BaselineIndex(Path(config["baseline"]), years, args.baseline_cache, build_if_missing=False) as index:
        index.verify_sources()
        result = worklist(args.cache, index, prior, covered=covered)
        index.verify_sources()
    result.update(prior_sha256=pointer["sha256"], b_sha256=hashes, prior_review_keys=len(covered))
    save(args.output, result, replace=True)
    print(json.dumps(result["stats"], sort_keys=True))


if __name__ == "__main__":
    main()
