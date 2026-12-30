"""A second distinct observation settles a trusted lead, without a network request.

This is an incremental index of reviewed, exact-host observations. It reads
neither OCR text nor job payloads. A host is credited when two different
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
from itertools import chain, islice
from pathlib import Path
from urllib.parse import urlsplit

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
CREATE TABLE IF NOT EXISTS discovery_windows(
    seq INTEGER PRIMARY KEY REFERENCES documents ON DELETE CASCADE,
    issued REAL NOT NULL, source TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS discovery_cursor(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1), seq INTEGER NOT NULL);
INSERT OR IGNORE INTO discovery_cursor VALUES(1,0);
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


def _header(entry):
    """reported_at is only an upper bound. A later Inbox receipt cannot date a discovery."""
    item = decode(entry)
    task = item["task"]
    observation = item.get("reported_at") or 0
    require(type(observation) in (float, int) and math.isfinite(observation)
            and observation >= 0, "invalid report clock")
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
        from .annual_fair import directory_year
        year = directory_year(task)
        if prior.get("historical_basis") and prior.get("carrier_publication_year") is not None:
            carrier = prior.get("carrier_publication_year")
            year = carrier if year is None or carrier == year else None
    if type(year) is not int or year not in YEARS:
        year = None
    return observation, content, identity, issue.get("id") or None, year, issue.get("series")


def _window(front, row):
    """Bound real extraction by a single Frontier clock, using indexed receipt lookups."""
    event = front.execute("""SELECT a.issued,a.reported,t.description,b.manifest
            FROM batches b JOIN attempts a ON a.attempt_id=b.attempt_id AND a.task_id=b.task_id
            JOIN tasks t ON t.task_id=b.task_id WHERE b.batch_id=? AND b.lost IS NULL
            AND a.reported=b.reported AND a.reported=? AND a.issued>0 AND a.issued<=a.reported""",
            (row["batch"], row["observed"])).fetchone()
    if not event:
        return None
    task, manifest = decode(event["description"]), decode(event["manifest"])
    issue = task.get("edition") or {}
    if (task["object_identity"] != row["identity_key"] or manifest["batch_id"] != row["batch"]
            or issue.get("series") != row["series"] or (issue.get("id") or None) != row["edition"]
            or manifest["binding"]["input"]["sha256"] != row["original"]):
        return None
    # Archive hosts can hold many different periodicals. A new issue from
    # the same series is useful evidence, but not an independent publisher.
    source = (("series:" + row["series"].casefold()) if row["series"]
              else urlsplit(task["source_url"]).hostname)
    return (row["seq"], event["issued"], source) if source else None


def _publisher(source):
    # Compare old and new windows alike. Variations of capitalization,
    # spacing or the DNS root dot do not create an independent publisher.
    if source.startswith("series:"):
        return "series:" + " ".join(source[7:].casefold().split())
    return source.rstrip(".").casefold()


def independent(left, right):
    return ((left["observed"] < right["issued"] or right["observed"] < left["issued"])
            and _publisher(left["source"]) != _publisher(right["source"])
            and left["original"] != right["original"]
            and left["identity_key"] != right["identity_key"]
            and not (left["edition"] and left["edition"] == right["edition"]))


def _pair(rows):
    # Input ordered by discovery. Prefer a pair of literal Web references on
    # ties. Retrying an original or splitting its records cannot mint credit.
    if len(rows) < 2 or all(_publisher(row["source"]) == _publisher(rows[0]["source"]) for row in rows):
        return None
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
        self.frontier = getattr(queue, "frontier", queue.root.parent / "frontier/frontier.sqlite")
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
            # A successful held replay can arrive after either cursor. Read
            # its exact original sequence without moving the normal cursor back.
            replay = box.execute("""SELECT seq,batch,version,extra,1 FROM follow.trust_events
                WHERE seq<=? ORDER BY seq LIMIT ?""", (start, min(16, take)))
            rows = box.execute("""SELECT r.rowid,r.batch_id,r.version,e.extra,
                EXISTS (SELECT 1 FROM follow.origins AS o WHERE o.batch=r.batch_id
                    AND o.version=r.version)
                FROM reviews r LEFT JOIN follow.trust_events e ON e.seq=r.rowid
                    AND e.batch=r.batch_id AND e.version=r.version
                WHERE r.rowid>? AND r.rowid<=?
                ORDER BY r.rowid LIMIT ?""", (start, last, take))
            docs, count = [], 0
            for seq, batch, version, extra, used in islice(chain(replay, rows), take):
                doc, refs = None, {}
                if used or extra is not None:
                    item = box.execute("""SELECT i.entry
                        FROM reviews r JOIN incoming i USING(batch_id)
                        WHERE r.rowid=? AND r.batch_id=? AND r.version=?
                        AND i.state='PROCESSED' AND i.result=r.result""", (seq,batch,version)).fetchone()
                    if item:
                        doc = _header(*item)
                        year = doc[4]
                        if extra is not None:
                            # Year and target zero keep a host-only observation
                            # from granting a query, an annual boost or an award.
                            refs = {name: (0, literal, line, 0, sign)
                                    for name, (literal,line,sign) in decode(extra).items()}
                        for name, y, target, literal, line, sign in box.execute("""
                            SELECT t.hostname,t.year,o.target,o.literal,o.line,o.sha256
                            FROM follow.origins o JOIN follow.targets t ON t.id=o.target
                            WHERE o.batch=? AND o.version=?""", (batch, version)):
                            # One real original, one host. Keep a recoverable
                            # witness, even if the known year is already in B.
                            candidate = (y if y == year else 0, literal, -line, -target, sign)
                            if name not in refs or refs[name] < candidate:
                                refs[name] = candidate
                docs.append((seq, batch, version, doc, refs, extra))
                count += len(refs)
                if count >= 4096:
                    break
            end = max(start, docs[-1][0]) if docs else start
            return end, checkpoint._anchor(box, end), last, docs

    def ingest(self, take=1024):
        with database(self.path) as db:
            start, anchor = db.execute("SELECT seq,anchor FROM cursor").fetchone()
            checked = db.execute("SELECT seq FROM discovery_cursor").fetchone()[0]
        end, mark, last, docs = self._read(start, anchor, integer(take, 1))
        if docs:
            late = [dict(seq=seq, batch=batch, observed=doc[0], original=doc[1], identity_key=doc[2],
                         edition=doc[3], series=doc[5])
                    for seq,batch,_,doc,refs,_ in docs if seq <= checked and doc and refs]
            reverified = {}
            if late:
                with portal.readonly(self.frontier) as front:
                    reverified = {row["seq"]: _window(front,row) for row in late}
            with database(self.path, write=True) as db:
                for seq, batch, version, doc, refs, _ in docs:
                    previous = db.execute("SELECT seq FROM documents WHERE batch=?", (batch,)).fetchone()
                    if previous:
                        if previous[0] > seq:
                            continue  # a newer version already displaced this repaired review
                        db.execute("INSERT OR IGNORE INTO dirty SELECT host FROM occurrences WHERE seq=?",
                                   (previous[0],))
                        db.execute("DELETE FROM documents WHERE seq=?", (previous[0],))
                    if doc and refs:
                        db.execute("INSERT INTO documents VALUES(?,?,?,?,?,?,?,?,?)", (seq,batch,version,*doc))
                        if reverified.get(seq):
                            db.execute("INSERT INTO discovery_windows VALUES(?,?,?)", reverified[seq])
                        db.executemany("INSERT INTO occurrences VALUES(?,?,?,?,?,?,?)", (
                            (host,seq,y,-target,literal,-line,sign) for host, (y,literal,line,target,sign)
                            in refs.items()))
                        db.executemany("INSERT OR IGNORE INTO dirty VALUES(?)", ((n,) for n in refs))
                require(db.execute("""UPDATE cursor SET seq=?,anchor=?,touched=?,horizon=?
                    WHERE seq=?""", (end,mark,time.time(),last,start)).rowcount, "concurrent pool cursor")
            done = [(seq,batch,version,extra) for seq,batch,version,_,_,extra in docs if extra is not None]
            if done:
                with database(self.queue.path, write=True) as db:
                    db.executemany("""DELETE FROM trust_events
                                   WHERE seq=? AND batch=? AND version=? AND extra=?""", done)
        return end, last, len(docs)

    def verify_windows(self, take=256):
        """Upgrade old and new observations in order. Missing proof never mints trust."""
        with database(self.path) as db:
            last = db.execute("SELECT seq FROM discovery_cursor").fetchone()[0]
            rows = db.execute("SELECT * FROM documents WHERE seq>? ORDER BY seq LIMIT ?",
                              (last, integer(take, 1))).fetchall()
        if not rows:
            return 0, 0
        with portal.readonly(self.frontier) as front:
            windows = [w for row in rows if (w := _window(front, row))]
        with database(self.path, write=True) as db:
            require(db.execute("UPDATE discovery_cursor SET seq=? WHERE seq=?",
                               (rows[-1]["seq"], last)).rowcount, "concurrent discovery window verification")
            db.executemany("INSERT INTO discovery_windows VALUES(?,?,?)", windows)
            db.execute("""INSERT OR IGNORE INTO dirty SELECT host FROM occurrences
                          WHERE seq>? AND seq<=?""", (last, rows[-1]["seq"]))
        return len(rows), len(windows)

    def settle(self, take=2048):
        """Replace every affected host and its reversible queue boosts atomically."""
        with database(self.path, write=True) as db:
            names = db.execute("SELECT host FROM dirty ORDER BY host LIMIT ?", (integer(take,1),)).fetchall()
            for (host,) in names:
                rows = db.execute("""SELECT o.seq,o.year,o.target,o.literal,
                    d.observed,d.original,d.identity_key,d.edition,w.issued,w.source
                    FROM occurrences o JOIN documents d USING(seq)
                    JOIN discovery_windows w USING(seq)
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
        checked, verified = self.verify_windows(min(take, 256))
        settled = self.settle(names)
        promoted = self.prioritize() if boost else 0
        return dict(seq=seq, horizon=horizon, reviews=n, settled=settled, priority=promoted,
                    windows_checked=checked, windows_verified=verified)


def snapshot(path, ledger, revision, *, now=None):
    """Net trusted leads after exact-key subtraction at the displayed revision."""
    now = time.time() if now is None else now
    with portal.readonly(location(path)) as db:
        _attach(db, "book", ledger)
        from .annual_fair import coverage_source, historical_holds
        effective = ""
        if coverage_source(db, attached=True) == "book.discovery_covered":
            head = db.execute("""SELECT value FROM book.discovery_policy_meta
                WHERE key='source_settlement:published_revision'""").fetchone()
            if head and revision is not None and revision < int(head[0]):
                held = historical_holds(db, revision)
                if held:
                    db.create_function("held_at_revision", 2, lambda h, y: (h, y) in held)
                    effective = "AND NOT held_at_revision(c.host,c.year)"
            else:
                effective = """AND EXISTS (SELECT 1 FROM book.discovery_covered k
                    WHERE k.hostname=c.host AND k.year=c.year)"""
        seq, _, touched, horizon = db.execute("SELECT * FROM cursor").fetchone()[1:]
        result = dict(seq=seq,observed=touched,horizon=horizon,
                      pending=db.execute("SELECT COUNT(*) FROM dirty").fetchone()[0],
                      revision=revision,hosts=0,undated=0,gross=[0,0],same=[0,0],
                      open=[0,0],converted=[0,0],hour=[0,0],years={})
        for year, anchors, accepted, n, weight, fresh, gain in db.execute(f"""
            SELECT c.year,c.anchors,coalesce(p.revision<=? {effective},0),count(*),sum(c.units),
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
