"""A second distinct observation settles a trusted lead, without a network request.

This is an incremental index of the exact B/A-screened follow-up pointers. It
reads neither OCR text nor job payloads. A host is credited when two different
originals were observed at different times. An annual lead needs an actual
edition context: the six search hypotheses are not six observations. Only A
can publish competition EED. Joining its published revision removes conversions
from the outstanding credit without changing either historical observation.
"""
from __future__ import annotations

import math
import sqlite3
import time
from collections import defaultdict
from pathlib import Path

from ..core import YEARS
from . import checkpoint, portal
from .common import bind, database, decode, digest, integer, require

DDL = """
CREATE TABLE IF NOT EXISTS cursor(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), seq INTEGER NOT NULL,
    anchor TEXT, touched REAL NOT NULL, horizon INTEGER NOT NULL);
INSERT OR IGNORE INTO cursor VALUES(1,0,NULL,0,0);
CREATE TABLE IF NOT EXISTS documents(
    seq INTEGER PRIMARY KEY, batch TEXT NOT NULL UNIQUE, version TEXT NOT NULL, observed REAL NOT NULL,
    original TEXT NOT NULL, identity_key TEXT NOT NULL, edition TEXT, year INTEGER, series TEXT);
CREATE TABLE IF NOT EXISTS occurrences(
    host TEXT NOT NULL, seq INTEGER NOT NULL REFERENCES documents ON DELETE CASCADE,
    year INTEGER NOT NULL, target INTEGER NOT NULL, literal INTEGER NOT NULL,
    line INTEGER NOT NULL, signature TEXT NOT NULL,
    PRIMARY KEY(host,seq)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS by_document ON occurrences(seq);
CREATE TABLE IF NOT EXISTS dirty(host TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS credits(
    host TEXT NOT NULL, year INTEGER NOT NULL, first_seq INTEGER NOT NULL, second_seq INTEGER NOT NULL,
    at REAL NOT NULL, units INTEGER NOT NULL, anchors INTEGER NOT NULL,
    urls INTEGER NOT NULL, PRIMARY KEY(host,year),
    CHECK(first_seq<>second_seq AND anchors BETWEEN 0 AND 2 AND urls BETWEEN 0 AND 2)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS credit_time ON credits(at);
CREATE TABLE IF NOT EXISTS boosts(target INTEGER PRIMARY KEY, host TEXT NOT NULL, grade INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS by_name ON boosts(host);
CREATE TABLE IF NOT EXISTS changes(target INTEGER PRIMARY KEY, grade INTEGER NOT NULL);
"""


def location(path):
    return Path(path).with_name("corroboration.sqlite")


def _header(entry, received):
    """Dates on media are hints about the context only. Never use file clocks."""
    item = decode(entry)
    task = item["task"]
    observation = item.get("reported_at")
    if observation is None:
        observation = received
    require(type(observation) in (float, int) and math.isfinite(observation)
            and observation > 0, "missing discovery time")
    content = digest(item["manifest"]["binding"]["input"]["sha256"])
    identity = digest(task["object_identity"])
    issue = task.get("edition") or {}
    prior = task.get("inspection_prior") or {}
    if issue:
        year = issue.get("year")
        stamp = issue.get("date")
        if stamp and str(year) != str(stamp)[:4]:
            year = None
    else:
        year = prior.get("carrier_publication_year") if prior.get("historical_basis") else None
    if type(year) is not int or year not in YEARS:
        year = None
    return observation, content, identity, issue.get("id") or None, year, issue.get("series")


def independent(left, right):
    return (left["observed"] != right["observed"]
            and left["original"] != right["original"]
            and left["identity_key"] != right["identity_key"]
            and not (left["edition"] and left["edition"] == right["edition"]))


def _pair(rows):
    # Input ordered by discovery. Prefer a pair of literal Web references on
    # ties. Retrying an original or splitting its records cannot mint credit.
    for j in range(1, len(rows)):
        for i in range(j):
            if independent(rows[i], rows[j]):
                return rows[i], rows[j]
    return None


def decide(rows):
    """One trusted host, then one lead per actual year with that host.

    Separate same-year pairs from a single dated reference corroborated by
    a different discovery of that host. An undated pair has no annual units.
    """
    pair = _pair(rows)
    if not pair:
        return
    yield 0, pair
    dated = defaultdict(list)
    for row in rows:
        if row["year"]:
            dated[row["year"]].append(row)
    for year, subset in dated.items():
        pair = _pair(subset)
        if not pair:
            pair = next(((a, b) for a in subset for b in rows if independent(a, b)), None)
        if pair:
            yield year, pair


def _attach(db, name, path):
    require(name in ("follow", "book"), "invalid pool dependency")
    db.execute(f"ATTACH DATABASE ? AS {name}", (Path(path).resolve().as_uri()+"?mode=ro",))


class Pool:
    def __init__(self, queue):
        self.queue = queue
        self.path = location(queue.path)
        with database(self.path, write=True, schema=DDL) as db:
            bind(db, "trusted-leads-v1", [queue.authority, queue.kind, list(YEARS)])

    def _read(self, start, anchor, take):
        # Independent, short read snapshots. No writes on review, A, or the
        # provider lock. Look up headers only for batches with actual leads.
        with portal.readonly(self.queue.root / "inbox.sqlite") as box:
            _attach(box, "follow", self.queue.path)
            last, tag = box.execute("SELECT last,anchor FROM follow.progress").fetchone()
            require(last >= start and checkpoint._anchor(box, start) == anchor
                    and checkpoint._anchor(box, last) == tag, "changed annual projection")
            if start == last:
                return start, anchor, last, []
            rows = box.execute("""SELECT r.rowid,r.batch_id,r.version,
                EXISTS (SELECT 1 FROM follow.origins AS o WHERE o.batch=r.batch_id
                    AND o.version=r.version)
                FROM reviews r WHERE r.rowid>? AND r.rowid<=?
                ORDER BY r.rowid LIMIT ?""", (start, last, take)).fetchall()
            docs, count = [], 0
            for seq, batch, version, used in rows:
                doc, refs = None, {}
                if used:
                    item = box.execute("""SELECT i.entry,i.received
                        FROM reviews r JOIN incoming i USING(batch_id)
                        WHERE r.rowid=? AND i.state='PROCESSED' AND i.result=r.result""", (seq,)).fetchone()
                    if item:
                        doc = _header(*item)
                        year = doc[4]
                        for name, y, target, literal, line, sign in box.execute("""
                            SELECT t.hostname,t.year,o.target,o.literal,o.line,o.sha256
                            FROM follow.origins o JOIN follow.targets t ON t.id=o.target
                            WHERE o.batch=? AND o.version=?""", (batch, version)):
                            # One real original, one host. Keep a recoverable
                            # witness, even if the known year is already in B.
                            candidate = (y if y == year else 0, literal, -line, -target, sign)
                            if name not in refs or refs[name] < candidate:
                                refs[name] = candidate
                docs.append((seq, batch, version, doc, refs))
                count += len(refs)
                if count >= 4096:
                    break
            end = docs[-1][0]
            return end, checkpoint._anchor(box, end), last, docs

    def ingest(self, take=1024):
        with database(self.path) as db:
            start, anchor = db.execute("SELECT seq,anchor FROM cursor").fetchone()
        end, mark, last, docs = self._read(start, anchor, integer(take, 1))
        if docs:
            with database(self.path, write=True) as db:
                for seq, batch, version, doc, refs in docs:
                    previous = db.execute("SELECT seq FROM documents WHERE batch=?", (batch,)).fetchone()
                    if previous:
                        db.execute("INSERT OR IGNORE INTO dirty SELECT host FROM occurrences WHERE seq=?",
                                   (previous[0],))
                        db.execute("DELETE FROM documents WHERE seq=?", (previous[0],))
                    if doc and refs:
                        db.execute("INSERT INTO documents VALUES(?,?,?,?,?,?,?,?,?)", (seq,batch,version,*doc))
                        db.executemany("INSERT INTO occurrences VALUES(?,?,?,?,?,?,?)", (
                            (host,seq,y,-target,literal,-line,sign) for host, (y,literal,line,target,sign)
                            in refs.items()))
                        db.executemany("INSERT OR IGNORE INTO dirty VALUES(?)", ((n,) for n in refs))
                require(db.execute("""UPDATE cursor SET seq=?,anchor=?,touched=?,horizon=?
                    WHERE seq=?""", (end,mark,time.time(),last,start)).rowcount, "concurrent pool cursor")
        return end, last, len(docs)

    def settle(self, take=2048):
        """Replace every affected host and its reversible queue boosts atomically."""
        with database(self.path, write=True) as db:
            names = db.execute("SELECT host FROM dirty ORDER BY host LIMIT ?", (integer(take,1),)).fetchall()
            for (host,) in names:
                rows = db.execute("""SELECT o.seq,o.year,o.target,o.literal,
                    d.observed,d.original,d.identity_key,d.edition
                    FROM occurrences o JOIN documents d USING(seq)
                    WHERE o.host=? ORDER BY observed,literal DESC,o.seq""", (host,)).fetchall()
                old = dict(db.execute("SELECT target,grade FROM boosts WHERE host=?", (host,)))
                db.execute("DELETE FROM credits WHERE host=?", (host,))
                new = {}
                for year, (a,b) in decide(rows):
                    urls = a["literal"]+b["literal"]
                    anchors = int(year and a["year"] == year)+int(year and b["year"] == year)
                    units = self.queue.units.get(host.rsplit(".",1)[-1],0) if year else 0
                    db.execute("INSERT INTO credits VALUES(?,?,?,?,?,?,?,?)",
                               (host,year,a["seq"],b["seq"],max(a["observed"],b["observed"]),
                                units,anchors,urls))
                    if year:
                        ref = a if a["year"] == year else b
                        new[ref["target"]] = 8*anchors + urls
                if old != new:
                    db.execute("DELETE FROM boosts WHERE host=?", (host,))
                    db.executemany("INSERT INTO boosts VALUES(?,?,?)",
                                   ((k,host,v) for k,v in new.items()))
                    db.executemany("INSERT OR REPLACE INTO changes VALUES(?,?)",
                                   ((k,new.get(k,0)) for k in old.keys() | new.keys()
                                    if old.get(k) != new.get(k)))
            db.executemany("DELETE FROM dirty WHERE host=?", names)
            return len(names)

    def prioritize(self, take=512):
        """Apply idempotently. Keep normal priority and all attempt/due state."""
        with database(self.path) as db:
            changes = db.execute("SELECT * FROM changes ORDER BY target LIMIT ?",(take,)).fetchall()
        if not changes:
            return 0
        with database(self.queue.path, write=True) as db:
            db.executemany("UPDATE targets SET priority=(priority % 8)+? WHERE id=?",
                           ((grade*8,target) for target,grade in changes))
        with database(self.path, write=True) as db:
            db.executemany("DELETE FROM changes WHERE target=? AND grade=?", changes)
        return len(changes)

    def tick(self, *, take=1024, names=2048, boost=True):
        seq, horizon, n = self.ingest(take)
        settled = self.settle(names)
        promoted = self.prioritize() if boost else 0
        return dict(seq=seq, horizon=horizon, reviews=n, settled=settled, priority=promoted)


def snapshot(path, ledger, revision, *, now=None):
    """Net trusted leads after exact-key subtraction at the displayed revision."""
    now = time.time() if now is None else now
    with portal.readonly(location(path)) as db:
        _attach(db, "book", ledger)
        seq, _, touched, horizon = db.execute("SELECT * FROM cursor").fetchone()[1:]
        result = dict(seq=seq,observed=touched,horizon=horizon,
                      pending=db.execute("SELECT COUNT(*) FROM dirty").fetchone()[0],
                      revision=revision,hosts=0,undated=0,gross=[0,0],same=[0,0],
                      open=[0,0],converted=[0,0],hour=[0,0],years={})
        for year, anchors, accepted, n, weight, fresh, gain in db.execute("""
            SELECT c.year,c.anchors,coalesce(p.revision<=?,0),count(*),sum(c.units),
              sum(c.at>=?),sum(CASE WHEN c.at>=? THEN c.units ELSE 0 END)
            FROM credits c LEFT JOIN book.discovery_seen s
              ON c.year>0 AND s.hostname=c.host AND s.year=c.year
            LEFT JOIN book.source_reviewed_publication_batches p ON p.batch_id=s.first_batch
            GROUP BY 1,2,3""", (revision,now-3600,now-3600)):
            if not year:
                result["hosts"] += n
                continue
            for key in ("gross", "converted" if accepted else "open"):
                result[key][0] += n
                result[key][1] += weight
            if not accepted:
                if anchors == 2:
                    result["same"][0] += n
                    result["same"][1] += weight
                result["hour"][0] += fresh
                result["hour"][1] += gain
                v = result["years"].setdefault(str(year), [0,0])
                v[0] += n
                v[1] += weight
        result["undated"] = result["hosts"] - db.execute(
            "SELECT count(DISTINCT host) FROM credits WHERE year>0").fetchone()[0]
        return result
