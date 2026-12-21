"""Revalidate only attested, unconsumed D112 assignments through normal discovery.

Old rows remain untouched, including document offsets and query digests. A new
publication always points at the real response to its own authorized GET.
"""
from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

from .common import MIB, bind, checked, decode, digest, fingerprint, integer, require, wire

SCHEMA = """
CREATE INDEX IF NOT EXISTS historical_sha ON searches(sha,state);
CREATE TABLE IF NOT EXISTS d112_continuation(
    seq INTEGER PRIMARY KEY REFERENCES catalogue(seq),
    state TEXT NOT NULL DEFAULT 'ready',
    checked_by INTEGER REFERENCES searches(id), doc_index INTEGER,
    last_failure INTEGER NOT NULL DEFAULT 0,
    UNIQUE(checked_by,doc_index));
CREATE INDEX IF NOT EXISTS continuation_ready ON d112_continuation(state,seq);
CREATE INDEX IF NOT EXISTS continuation_result ON d112_continuation(checked_by,seq);
"""
PREFIX = "resume-d112-"


def initialize(db, kind, config):
    if config is None:
        return None
    require(set(config) == {"path", "sha256"}, "expected pinned continuation manifest")
    path, pin = Path(config["path"]), digest(config["sha256"])
    size = integer(path.stat().st_size, 1, 64*MIB)
    raw = checked(path, size, pin).read_bytes()
    from hashlib import sha256
    require(sha256(raw).hexdigest() == pin, "changed continuation")
    spec = decode(raw)
    require(set(spec) == {"schema", "data_kind", "positions", "d112", "registry",
                          "delivery_sha256", "excluded_windows_sha256"}
            and spec["schema"] == "d140.unissued.d112.v1" and spec["data_kind"] == kind,
            "wrong continuation scope")
    digest(spec["delivery_sha256"])
    digest(spec["excluded_windows_sha256"])
    binding = json.loads(db.execute("SELECT value FROM identity WHERE name='d140.d112.v1'").fetchone()[0])
    require(isinstance(binding,list) and len(binding)>=4 and binding[3] == {k: digest(spec[k]) for k in ("d112", "registry")}, "different handoff")
    positions = spec["positions"]
    require(set(positions) <= {"editions", "win64"} and positions, "invalid assignment source")
    total = 0
    for seqs in positions.values():
        require(isinstance(seqs, list) and seqs == sorted({integer(v, 1) for v in seqs}),
                "expected unique ordered allocation positions")
        total += len(seqs)
    require(total, "empty continuation")
    existing = db.execute("SELECT 1 FROM identity WHERE name='unissued-d112-v1'").fetchone()
    bind(db, "unissued-d112-v1", [kind, pin, total])
    if not existing:
        require(not db.execute("SELECT 1 FROM d112_continuation LIMIT 1").fetchone(),
                "unbound continuation")
        db.executemany("""INSERT INTO d112_continuation(seq)
            SELECT c.seq FROM catalogue c WHERE c.origin=? AND c.origin_seq=? AND c.search IS NULL
            AND NOT EXISTS (SELECT 1 FROM legacy_items l WHERE l.id=c.id)
            AND EXISTS (SELECT 1 FROM searches s WHERE s.sha=c.query_sha256 AND s.state='ok'
                AND s.decision IS NULL AND c.doc_index<s.received)""",
            ((table, n) for table, rows in positions.items() for n in rows))
    require(db.execute("SELECT count(*) FROM d112_continuation").fetchone()[0] == total,
            "missing, allocated or unverified D112 candidate")
    return pin


def link(program, ids):
    if len(ids) == 1:
        return program.url(program.CONSTRAINT + f'identifier:"{ids[0]}"', 1)
    return program.url(program.CONSTRAINT + 'identifier:("' + '" OR "'.join(ids) + '")', 1)


def rotate(db, features, number):
    if "continuation" in features:
        db.executemany("UPDATE d112_continuation SET last_failure=? WHERE seq=? AND state='ready'",
                       ((number, key) for key in features["continuation"]["rows"]))


def rejected(cost):
    return (cost and not cost.get("unknown", True) and not cost.get("retry_after_s")
            and cost.get("requests", 0) >= 2 and cost.get("last_status") in (400, 414))


def width(db):
    # Probe in smaller groups when a concrete request failed. A single bad
    # catalogue key can never put the whole endpoint in exponential backoff.
    maximum = None
    excluded = set()
    for url, raw, blob in db.execute("""SELECT s.url,s.cost,d.features FROM searches s
            JOIN decisions d ON d.digest=s.decision
            WHERE s.topic LIKE 'resume-d112-%' AND s.state='OSError'
             AND json_extract(s.cost,'$.last_status') IN (400,414) ORDER BY s.id DESC"""):
        if rejected(decode(raw)):
            keys = decode(blob)["continuation"]["rows"]
            if len(keys) == 1:
                excluded.add(keys[0])
            else:
                target = len(url) // 2
                maximum = min(maximum, target) if maximum else target
    return maximum, excluded


def choose(producer, db, scores, ordinary):
    """Interleave new searches with the old tail. Never issue the old page again."""
    if not producer.continuation:
        return None
    last = db.execute("SELECT topic FROM searches ORDER BY id DESC LIMIT 1").fetchone()
    if ordinary and last and (last[0] or "").startswith(PREFIX):
        return None
    # D112's recent literal yield comes first. Cycle through different series
    # before asking for multiple editions of the same title.
    order = []
    maximum, excluded = width(db)
    occurrence = Counter()
    for key, name, series, failed in db.execute("""SELECT p.seq,c.id,c.series,p.last_failure FROM d112_continuation p
            JOIN catalogue c ON c.seq=p.seq WHERE p.state='ready' ORDER BY p.last_failure,p.seq"""):
        if key in excluded:
            continue
        order.append((failed, occurrence[series], -scores.get(series, 0), key, name))
        occurrence[series] += 1
    if not order:
        return None
    from .periodical import _ITEM
    chosen, ids = [], []
    length = len(producer.program.CONSTRAINT) + len('identifier:()')
    for _, _, _, key, name in sorted(order):
        require(_ITEM.fullmatch(name), "invalid historical identifier")
        length += len(name) + 2 + (4 if ids else 0)
        if length > 3200 or (maximum and ids and len(link(producer.program, ids + [name])) > maximum):
            break
        chosen.append(key)
        ids.append(name)
    require(chosen, "oversized continuation identifier")
    source = dict(manifest=producer.continuation, rows=chosen)
    return PREFIX + fingerprint(source), link(producer.program, ids), source


def stage(producer, db, event, features, raw, proof, scores):
    """Bind today's exact identifier, year and edition to yesterday's allocation."""
    from .periodical import _eligible, _page
    selection = features["continuation"]
    keys = selection["rows"]
    require(selection["manifest"] == producer.continuation and producer.continuation
            and PREFIX + fingerprint(selection) == event["topic"] and keys
            and len(keys) == len(set(keys)), "changed continuation selection")
    items = {}
    for key in keys:
        r = db.execute("""SELECT c.* FROM d112_continuation p JOIN catalogue c ON p.seq=c.seq
            WHERE p.seq=? AND p.state='ready' AND c.search IS NULL
              AND c.origin IN ('editions','win64')
              AND NOT EXISTS(SELECT 1 FROM legacy_items l WHERE l.id=c.id)""", (integer(key, 1),)).fetchone()
        require(r and r["id"] not in items, "historical assignment no longer available")
        items[r["id"]] = r
    require(event["url"] == link(producer.program, list(items)), "different continuation query")
    docs, found = _page(raw, event["url"])
    ids = [doc.get("identifier") for doc in docs]
    require(len(docs) == found == len(set(ids)) and set(ids) <= items.keys(),
            "unexpected continuation response")
    rows, _, _ = producer.program.candidates(raw, event["url"], set(), scores)
    by_id = {row[0]:row for row in rows}
    decisions = Counter()
    updates = []
    for name, source in items.items():
        row = by_id.get(name)
        state = "unavailable"
        if row is not None and _eligible(row, docs[row[3]]):
            if (row[1], row[4], row[5], row[6]) != tuple(source[k] for k in ("series","year","date","alias")):
                state = "changed"
            elif db.execute("SELECT 1 FROM reserved WHERE tag=?",
                            (producer.program.tag(name.casefold()),)).fetchone():
                state = "reserved"
            else:
                state = "matched"
        decisions[state] += 1
        updates.append((state, event["id"], row[3] if state == "matched" else None, source["seq"]))
    accepted = decisions["matched"]
    stats = dict(decisions, checked=len(items), accepted=accepted, received=len(docs))
    with db:
        db.execute("BEGIN IMMEDIATE")
        changed = db.executemany("""UPDATE d112_continuation SET state=?, checked_by=?, doc_index=?
                      WHERE seq=? AND state='ready'""", updates)
        require(changed.rowcount == len(keys), "concurrent continuation")
        require(db.execute("""UPDATE searches SET state=?,received=?,found=?,added=0,total=?,diagnostics=?
              WHERE id=? AND state='acquired'""",
              ("staged" if accepted else "ok", len(docs), proof["found"], accepted,
               wire(stats), event["id"])).rowcount, "changed continuation receipt")
    return stats


def rows(db, number, count, sent):
    return db.execute("""SELECT c.id,c.series,s.sha,p.doc_index,c.year,c.date,c.alias
        FROM d112_continuation p JOIN catalogue c ON c.seq=p.seq JOIN searches s ON s.id=p.checked_by
        WHERE p.checked_by=? AND p.state='matched' ORDER BY p.seq LIMIT ? OFFSET ?""", (number,count,sent))
