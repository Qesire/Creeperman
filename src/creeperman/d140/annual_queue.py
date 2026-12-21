"""Incremental D140-only bridge from reviewed references to exact host-year checks.

No network, score or original file is accessed here. Job identity is independent
of the number of observations; the original line and current review remain
necessary for a query as well as for any subsequent award.
"""
from __future__ import annotations

import hashlib
import tempfile
import time
from pathlib import Path

from ..cdx import QUERY_SCOPE, annual_params
from ..core import YEARS, canonical, url_host
from ..year_masks import accepted_masks, baseline_masks
from . import annual_frame as frame, checkpoint, portal, workplan
from .common import bind, database, decode, digest, integer, mkdir, require


DDL = """
CREATE TABLE IF NOT EXISTS progress(
 id INTEGER PRIMARY KEY CHECK(id=1), last INTEGER NOT NULL, anchor TEXT,
 projected INTEGER NOT NULL, hit_b INTEGER NOT NULL, hit_a INTEGER NOT NULL);
INSERT OR IGNORE INTO progress VALUES(1,0,NULL,0,0,0);
CREATE TABLE IF NOT EXISTS targets(
 id INTEGER PRIMARY KEY, hostname TEXT NOT NULL, year INTEGER NOT NULL,
 explicit INTEGER NOT NULL, state TEXT NOT NULL, created REAL NOT NULL, due REAL NOT NULL DEFAULT 0,
 attempts INTEGER NOT NULL DEFAULT 0, result BLOB, first_seen INTEGER NOT NULL, UNIQUE(hostname,year));
CREATE INDEX IF NOT EXISTS ready_targets ON targets(state,explicit DESC,due,id);
CREATE TABLE IF NOT EXISTS origins(
 target INTEGER NOT NULL REFERENCES targets(id),batch TEXT NOT NULL,version TEXT NOT NULL,
 line INTEGER NOT NULL,literal INTEGER NOT NULL,sha256 TEXT NOT NULL,
 PRIMARY KEY(target,batch,version,line,sha256)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS source_targets ON origins(batch,version);
CREATE TABLE IF NOT EXISTS resolutions(
 target INTEGER PRIMARY KEY REFERENCES targets(id),at REAL,published TEXT,receipt BLOB);
CREATE INDEX IF NOT EXISTS annual_resolution_time ON resolutions(at);
CREATE TABLE IF NOT EXISTS held(
 batch TEXT, version TEXT, reason TEXT NOT NULL, at REAL NOT NULL, PRIMARY KEY(batch,version));
"""


def projection(root, receipts, authority):
    """Rebuild the old routing decisions on the exact evidence supplied to this reviewer."""
    consumer, kind, selected = frame.select_receipts(root, receipts)
    versions = {}
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp) / "plan"
        result = workplan.build_workplan(frame.scan(root, consumer, kind, selected, authority, versions),
                                          model=root / "authority/model.json", out=folder, data_kind=kind)
        require(result["capture_model_sha256"] == authority["model_sha256"], "capture model differs")
        require(not result["counts"]["blocked_sources"], "unverified review in annual projection")
        return versions, list(frame.lines(folder / "capture-origins.jsonl"))


def _receipt(raw):
    result = decode(raw)
    return {k: result[k] for k in ("batch_id", "node_id", "receipt_id", "sha256")}


def eligible(row):
    """Allow an explicit Web reference or a legacy lookup-only Web hypothesis, never FTP."""
    try:
        annual_params(row["hostname"], row["year"])
        if url_host(row["query_url"]) != row["hostname"]:
            return False
        if frame.exact_reference(row):
            return True
        return (not row.get("observed_url") and row.get("query_assumption") in (
            "http_scheme_for_literal_www_lookup", "retained_csv_link_requires_independent_capture",
            "legacy_source_link_token_integrity_unknown"))
    except (KeyError, ValueError, TypeError, AttributeError):
        return False


def verified_origin(root, authority, target, locator):
    """Replay the parser/sidecar binding before settlement. A pointer alone has no evidentiary value."""
    bid = digest(locator["batch"])
    with portal.readonly(root / "inbox.sqlite") as db:
        row = db.execute("SELECT receipt FROM incoming WHERE batch_id=? AND state='PROCESSED'", (bid,)).fetchone()
    require(row, "origin no longer reviewed")
    versions, origins = projection(root, [_receipt(row[0])], authority)
    require(versions.get(bid) == locator["version"], "superseded origin")
    matches = [item for item in origins if item["job"] == bid and item["hostname"] == target["hostname"]
               and item["year"] == target["year"] and item["parser_record_line"] == locator["line"]
               and hashlib.sha256(canonical(item)).hexdigest() == digest(locator["sha256"])
               and eligible(item) and frame.exact_reference(item) == bool(locator["literal"])]
    require(len(matches) == 1, "annual origin did not reproduce")
    return matches[0]


class Queue:
    def __init__(self, root, path, *, clock=time.time):
        self.root, self.path, self.clock = Path(root), Path(path), clock
        auth = decode((self.root / "authority/frozen.json").read_bytes())
        self.kind, self.authority = auth["data_kind"], auth["authority"]
        mkdir(self.path.parent)
        with database(self.path, write=True, schema=DDL) as db:
            bind(db, "annual-sources-v1", [self.kind, self.authority, QUERY_SCOPE, list(YEARS)])

    def _frame(self, limit, max_bytes):
        with database(self.path) as db:
            last, anchor = db.execute("SELECT last,anchor FROM progress").fetchone()
        selection = []
        seen, size = last, 0
        with portal.readonly(self.root / "inbox.sqlite") as db:
            require(checkpoint._anchor(db, last) == anchor, "different receipt history")
            for row in db.execute("""SELECT r.rowid seq,r.result,i.receipt,
                    json_extract(i.entry,'$.manifest.uncompressed_bytes') AS bytes,
                    i.state='PROCESSED' AND i.result=r.result AS active
                    FROM reviews r JOIN incoming i USING(batch_id)
                    WHERE r.rowid>? ORDER BY r.rowid LIMIT ?""", (last, limit)):
                if row["active"] and decode(row["result"])["gaps"]:
                    if selection and size + row["bytes"] > max_bytes:
                        break
                    size += row["bytes"]
                    selection.append(_receipt(row["receipt"]))
                seen = row["seq"]
            return last, seen, checkpoint._anchor(db, seen), selection

    def project(self, frozen, *, limit=256, max_bytes=4 << 20):
        require(frozen.authority == self.authority["id"] and frozen.kind == self.kind
                and set(frozen.index.years) == set(YEARS), "different baseline")
        last, seen, anchor, selection = self._frame(integer(limit, 1), integer(max_bytes, 1))
        if seen == last:
            return dict(state="idle", reviewed=seen)
        failed = []
        versions, origins = {}, []
        def visit(rows):
            if not rows:
                return
            try:
                mapped, events = projection(self.root, rows, self.authority)
            except (ValueError, TypeError, KeyError, AttributeError) as exc:
                if len(rows) > 1:
                    visit(rows[:len(rows)//2])
                    visit(rows[len(rows)//2:])
                else:
                    failed.append((rows[0]["batch_id"], type(exc).__name__))
                return
            versions.update(mapped)
            origins.extend(r for r in events if eligible(r))

        visit(selection)
        wanted = {r["hostname"] for r in origins}
        frozen.index.verify_sources()
        bm = baseline_masks(frozen.index, wanted)
        frozen.index.verify_sources()
        with portal.readonly(self.root / "authority/ledger.sqlite") as ledger:
            am = accepted_masks(ledger, wanted)
        _, _, refs, stats = frame.reconcile(origins, versions, bm, am)
        with portal.readonly(self.root / "inbox.sqlite") as box, database(self.path, write=True) as db:
            require(anchor == checkpoint._anchor(box, seen), "review history changed during projection")
            for bid, version in versions.items():
                require(box.execute("""SELECT 1 FROM incoming WHERE state='PROCESSED' AND batch_id=?
                         AND json_extract(result,'$.review_version')=?""", (bid, version)).fetchone(),
                        "projected version has been superseded")
            for bid, reason in failed:
                row = box.execute("SELECT result FROM incoming WHERE batch_id=?", (bid,)).fetchone()
                db.execute("INSERT OR IGNORE INTO held VALUES(?,?,?,?)",
                           (bid, digest(decode(row[0])["review_version"]), reason, self.clock()))
            new = store(db, refs, self.clock(), seen)
            require(db.execute("""UPDATE progress SET last=?,anchor=?,projected=projected+?,
                hit_b=hit_b+?,hit_a=hit_a+? WHERE id=1 AND last=?""",
                (seen, anchor, len(versions), stats["in_baseline"], stats["already_reviewed"], last)).rowcount,
                "concurrent projection")
        return dict(state="projected", reviewed=seen, sources=len(versions), blocked=len(failed),
                    created=new, **stats)

    def current(self, row):
        with database(self.path) as db, portal.readonly(self.root / "inbox.sqlite") as box:
            for source in db.execute("""SELECT * FROM origins WHERE target=?
                        ORDER BY literal DESC,batch,line""", (row["id"],)):
                if box.execute("""SELECT 1 FROM incoming WHERE batch_id=? AND state='PROCESSED'
                        AND json_extract(result,'$.review_version')=?""", (source["batch"], source["version"])).fetchone():
                    return dict(source)
        return None

    def ready(self, limit):
        with database(self.path) as db:
            return [dict(row) for row in db.execute("""SELECT * FROM targets WHERE state='pending'
                   AND due<=? ORDER BY explicit DESC,due,id LIMIT ?""", (self.clock(), limit))]

    def summary(self):
        with database(self.path) as db:
            states = dict(db.execute("SELECT state,count(*) FROM targets GROUP BY state"))
            summary = dict(db.execute("SELECT * FROM progress").fetchone())
            explicit = db.execute("SELECT count(*) FROM targets WHERE explicit=1").fetchone()[0]
            held = db.execute("SELECT count(*) FROM held").fetchone()[0]
        return dict(targets=sum(states.values()), pending=states.get("pending", 0),
                    witnesses=sum(states.get(s, 0) for s in ("witness", "settled", "manual")),
                    states=states, explicit=explicit, held=held, reviewed=summary["last"])


def store(db, refs, now, seen):
    new = 0
    for ref in refs:
        name, year = ref["hostname"], ref["year"]
        annual_params(name, year)
        explicit = int(any(loc["literal_web"] for loc in ref["origins"]))
        new += db.execute("""INSERT OR IGNORE INTO targets(hostname,year,explicit,state,created,first_seen)
                            VALUES(?,?,?,'pending',?,?)""", (name, year, explicit, now, seen)).rowcount
        target, old, state = db.execute("SELECT id,explicit,state FROM targets WHERE hostname=? AND year=?",
                                        (name, year)).fetchone()
        if explicit > old or state in ("superseded", "origin_review"):
            db.execute("""UPDATE targets SET explicit=max(explicit,?),
                state=CASE WHEN state IN ('superseded','origin_review') THEN 'pending' ELSE state END WHERE id=?""", (explicit, target))
        for loc in ref["origins"]:
            db.execute("INSERT OR IGNORE INTO origins VALUES(?,?,?,?,?,?)",
                       (target, digest(loc["batch"]), digest(loc["review"]), integer(loc["line"], 1),
                        int(loc["literal_web"]), digest(loc["origin_sha256"])))
    return new
