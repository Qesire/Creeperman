"""Incremental D140-only bridge from reviewed references to exact host-year checks.

No network, score or original file is accessed here. Job identity is independent
of the number of observations; the original line and current review remain
necessary for a query as well as for any subsequent award.
"""
from __future__ import annotations

import hashlib
import threading
import time
from collections import OrderedDict
from pathlib import Path

from ..cdx import QUERY_SCOPE, annual_params
from ..core import YEARS, bit, canonical, host, sha, url_host, weights
from ..year_masks import baseline_masks
from . import annual_frame as frame, checkpoint, portal
from .common import bind, database, decode, digest, integer, mkdir, require, wire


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
CREATE TABLE IF NOT EXISTS issue_points(
 hostname TEXT NOT NULL, year INTEGER NOT NULL, role TEXT NOT NULL, units INTEGER NOT NULL,
 batch TEXT NOT NULL, version TEXT NOT NULL, line INTEGER NOT NULL, series TEXT NOT NULL,
 processed REAL NOT NULL, PRIMARY KEY(hostname,year)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS issue_time ON issue_points(processed);
CREATE TABLE IF NOT EXISTS planning_version(id INTEGER PRIMARY KEY, previous_end INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS held(
 batch TEXT, version TEXT, reason TEXT NOT NULL, at REAL NOT NULL, PRIMARY KEY(batch,version));
CREATE TABLE IF NOT EXISTS trust_events(
 seq INTEGER PRIMARY KEY, batch TEXT NOT NULL, version TEXT NOT NULL, extra BLOB NOT NULL);
"""


def projection(root, receipts, authority, *, points=None):
    """Rebuild the verified routing decisions without materializing any report files."""
    consumer, kind, selected = frame.select_receipts(root, receipts)
    events, staged = [], []

    def add(row, record):
        events.append(row)
        if (points is not None and record.get("kind") == "periodical_reference"
                and row["year"] == record.get("publication_year") and eligible(row)):
            ocr = record["ocr"]
            role = "dot_space" if ocr.get("repair") else ocr["role"]
            require(role in ("literal_web_address", "literal_name", "address_domain_only", "dot_space")
                    and ocr["year"] == row["year"], "wrong edition lead")
            staged.append((row["job"], row["parser_record_line"], row["hostname"], row["year"],
                           role, ocr["series"]))

    versions = frame._project(root, consumer, kind, selected, authority, add)
    if points is not None:
        points.extend(staged)
    return versions, events


def _receipt(raw):
    result = decode(raw)
    return {k: result[k] for k in ("batch_id", "node_id", "receipt_id", "sha256")}


def _trust_events(db, box, versions, origins, refs, repaired):
    """Pass only observations missing from annual routing, plus repaired review IDs.

    Covered or out-of-edition references may corroborate a different document.
    They cannot create annual targets. One locator per host and original suffices.
    The consumer removes the handoff after its own transaction commits.
    """
    routed = {(loc["batch"], ref["hostname"]) for ref in refs for loc in ref["origins"]}
    extra = {bid: {} for bid in repaired}
    for origin in origins:
        bid, name = origin["job"], origin["hostname"]
        if (bid, name) in routed:
            continue
        entries = extra.setdefault(bid, {})
        key = (int(frame.exact_reference(origin)), -origin["parser_record_line"])
        if name not in entries or key > entries[name][:2]:
            entries[name] = (*key, hashlib.sha256(canonical(origin)).hexdigest())
    for bid, entries in extra.items():
        version = versions[bid]
        seq = box.execute("SELECT rowid FROM reviews WHERE batch_id=? AND version=?", (bid, version)).fetchone()
        require(seq, "missing review for trust handoff")
        db.execute("INSERT OR REPLACE INTO trust_events VALUES(?,?,?,?)", (seq[0], bid, version, wire(entries)))


def eligible(row):
    """Allow an explicit Web reference or a legacy lookup-only Web hypothesis, never FTP."""
    try:
        if host(row["hostname"]) != row["hostname"] or row["year"] not in YEARS:
            return False
        if url_host(row["query_url"]) != row["hostname"]:
            return False
        if frame.exact_reference(row):
            return True
        return (not row.get("observed_url") and row.get("query_assumption") in (
            "http_scheme_for_literal_www_lookup", "retained_csv_link_requires_independent_capture",
            "legacy_source_link_token_integrity_unknown", "ocr_exact_host_lookup:literal_name",
            "ocr_exact_host_lookup:address_domain_only", "ocr_exact_host_lookup:literal_web_address",
            "ocr_exact_host_lookup:dot_space"))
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
        self._guard, self._proofs = threading.Lock(), OrderedDict()
        model = self.root / "authority/model.json"
        require(sha(model) == self.authority["model_sha256"], "different English weights")
        self.units = {k: int(v*10000) for k, v in weights(model).items()}
        mkdir(self.path.parent)
        with database(self.path, write=True, schema=DDL) as db:
            bind(db, "annual-sources-v1", [self.kind, self.authority, QUERY_SCOPE, list(YEARS)])
            if "priority" not in {row[1] for row in db.execute("PRAGMA table_info(targets)")}:
                db.execute("ALTER TABLE targets ADD COLUMN priority INTEGER NOT NULL DEFAULT 0")
            db.execute("""CREATE INDEX IF NOT EXISTS ranked_targets
                          ON targets(state,explicit DESC,priority DESC,due,id)""")
            db.execute("""CREATE INDEX IF NOT EXISTS dated_fresh ON targets(priority DESC,id DESC)
                          WHERE state='pending' AND attempts=0 AND explicit=1 AND priority BETWEEN 3 AND 5""")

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

    def project(self, frozen, *, limit=256, max_bytes=4 << 20, replay_held=None):
        """Project new reviews or retry exactly one repaired (batch, version).

        A held retry is local and never rewinds the review cursor. The same
        immutable receipt must still be current, even if the caller supplied a
        version from a previous review. Repeated successful retries are idle.
        """
        require(frozen.authority == self.authority["id"] and frozen.kind == self.kind
                and set(frozen.index.years) == set(YEARS), "different baseline")
        # Reproject only local D140 review receipts on a route expansion.
        # Existing query results, reservations and all costs remain intact.
        with database(self.path) as db:
            bootstrap = not db.execute("SELECT 1 FROM planning_version WHERE id=2").fetchone()
        if bootstrap and replay_held is None:
            with portal.readonly(self.root / "inbox.sqlite") as box, database(self.path, write=True) as db:
                if db.execute("INSERT OR IGNORE INTO planning_version SELECT 2,last FROM progress").rowcount:
                    last, anchor = db.execute("SELECT last,anchor FROM progress").fetchone()
                    require(checkpoint._anchor(box, last) == anchor, "different receipt history")
                    db.execute("UPDATE progress SET last=0,anchor=NULL,projected=0,hit_b=0,hit_a=0")
        if replay_held is not None:
            batch, version = map(digest, replay_held)
            with database(self.path) as db:
                last, anchor = db.execute("SELECT last,anchor FROM progress").fetchone()
                if not db.execute("SELECT 1 FROM held WHERE batch=? AND version=?", (batch, version)).fetchone():
                    return dict(state="idle", reviewed=last)
            with portal.readonly(self.root / "inbox.sqlite") as box:
                row = box.execute("""SELECT receipt FROM incoming WHERE batch_id=? AND state='PROCESSED'
                                  AND json_extract(result,'$.review_version')=?""", (batch, version)).fetchone()
                require(row and checkpoint._anchor(box, last) == anchor, "held review is no longer current")
                selection, seen = [_receipt(row[0])], last
        else:
            last, seen, anchor, selection = self._frame(integer(limit, 1), integer(max_bytes, 1))
        if seen == last and not selection:
            return dict(state="idle", reviewed=seen)
        failed = []
        versions, origins, points = {}, [], []
        def visit(rows):
            if not rows:
                return
            try:
                tmp = []
                mapped, events = projection(self.root, rows, self.authority, points=tmp)
            except (ValueError, TypeError, KeyError, AttributeError, FileNotFoundError) as exc:
                if len(rows) > 1:
                    visit(rows[:len(rows)//2])
                    visit(rows[len(rows)//2:])
                else:
                    failed.append((rows[0]["batch_id"], type(exc).__name__))
                return
            points.extend(tmp)
            versions.update(mapped)
            origins.extend(filter(frame.per_line(eligible), events))

        visit(selection)
        wanted = {r["hostname"] for r in origins}
        frozen.index.verify_sources()
        bm = baseline_masks(frozen.index, wanted)
        frozen.index.verify_sources()
        from .annual_fair import covered_masks, narrow
        with portal.readonly(self.root / "authority/ledger.sqlite") as ledger:
            am = covered_masks(ledger, wanted)
        _, _, refs, stats = frame.reconcile(origins, versions, bm, am)
        with portal.readonly(self.root / "inbox.sqlite") as box, database(self.path, write=True) as db:
            require(anchor == checkpoint._anchor(box, seen), "review history changed during projection")
            repaired = set()
            for bid, version in versions.items():
                require(box.execute("""SELECT 1 FROM incoming WHERE state='PROCESSED' AND batch_id=?
                         AND json_extract(result,'$.review_version')=?""", (bid, version)).fetchone(),
                        "projected version has been superseded")
                if db.execute("DELETE FROM held WHERE batch=? AND version=?", (bid, version)).rowcount:
                    repaired.add(bid)
            for bid, reason in failed:
                row = box.execute("SELECT result FROM incoming WHERE batch_id=?", (bid,)).fetchone()
                db.execute("INSERT OR IGNORE INTO held VALUES(?,?,?,?)",
                           (bid, digest(decode(row[0])["review_version"]), reason, self.clock()))
            timing = {bid: box.execute("SELECT processed FROM incoming WHERE batch_id=?", (bid,)).fetchone()[0]
                      for bid in {r[0] for r in points}}
            for bid, line, name, year, role, series in sorted(points, key=lambda r: (timing[r[0]], r[0], r[1])):
                if (bm[name] | am.get(name, 0)) & bit(year):
                    continue
                db.execute("INSERT OR IGNORE INTO issue_points VALUES(?,?,?,?,?,?,?,?,?)", (
                    name, year, role, self.units.get(name.rsplit(".", 1)[-1], 0),
                    bid, versions[bid], line, series, timing[bid]))
            refs, dated = narrow(box, versions, refs)
            # A dated boost must come from a retained origin on this key.
            # The first-appearance statistic cannot repair conflicting dates.
            new = store(db, refs, self.clock(), seen, issue_years=dated, checked_coverage=True)
            _trust_events(db, box, versions, origins, refs, repaired)
            require(db.execute("""UPDATE progress SET last=?,anchor=?,projected=projected+?,
                hit_b=hit_b+?,hit_a=hit_a+? WHERE id=1 AND last=?""",
                (seen, anchor, len(versions), stats["in_baseline"], stats["already_reviewed"], last)).rowcount,
                "concurrent projection")
        return dict(state="projected", reviewed=seen, sources=len(versions), blocked=len(failed),
                    created=new, **stats)

    def prove_before_spend(self, target, locator):
        """Check a processed origin once per immutable file version, not per host.

        Rebuild on any changed input. This cache never authorizes settlement,
        which independently reproduces the selected origin and raw capture.
        """
        name, year = target["hostname"], target["year"]
        bid, version = digest(locator["batch"]), digest(locator["version"])
        key = (name, year, locator["line"], bool(locator["literal"]), digest(locator["sha256"]))
        with portal.readonly(self.root / "inbox.sqlite") as box:
            row = box.execute("""SELECT result,receipt,entry FROM incoming
                               WHERE batch_id=? AND state='PROCESSED'""", (bid,)).fetchone()
            require(row and decode(row["result"])["review_version"] == version, "superseded issue")
            receipt = _receipt(row["receipt"])
            policy = digest(decode(row["result"])["policy_sha256"])
            signature = tuple(hashlib.sha256(x.encode() if isinstance(x, str) else x).digest() for x in row)
        folder = self.root / "reviews" / bid / version
        paths = [folder / p for p in ("prepared.json", "parser.jsonl", "review.jsonl")]
        from .review_store import access
        access(paths[0])
        paths.extend([self.root / "authority/model.json", self.root / "receipts/received" / (bid + ".json")])
        shared = self.root / "policies" / (policy + ".json")
        if shared.exists():
            paths.append(shared)

        def stamp():
            result = []
            for path in paths:
                require(path.is_file() and not path.is_symlink(), "unavailable reviewed origin")
                st = path.stat()
                result.append((st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns))
            return signature, tuple(result)

        with self._guard:
            stamp1 = stamp()
            prior = self._proofs.get(bid)
            if not prior or prior[0] != stamp1:
                versions, origins = projection(self.root, [receipt], self.authority)
                require(versions.get(bid) == version and stamp1 == stamp(), "origin changed while reading")
                eligible_row, literal = frame.per_line(eligible), frame.per_line(frame.exact_reference)
                proofs = {(o["hostname"], o["year"], o["parser_record_line"], literal(o),
                           hashlib.sha256(canonical(o)).hexdigest()) for o in origins if eligible_row(o)}
                self._proofs[bid] = stamp1, proofs
                self._proofs.move_to_end(bid)
                while len(self._proofs) > 1 and (len(self._proofs) > 128 or
                        sum(len(v[1]) for v in self._proofs.values()) > 32768):
                    self._proofs.popitem(last=False)
            self._proofs.move_to_end(bid)
            require(key in self._proofs[bid][1], "different issue source")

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
            from .annual_fair import ready
            return ready(self, db, limit)

    def summary(self):
        with database(self.path) as db:
            states = dict(db.execute("SELECT state,count(*) FROM targets GROUP BY state"))
            summary = dict(db.execute("SELECT * FROM progress").fetchone())
            explicit = db.execute("SELECT count(*) FROM targets WHERE explicit=1").fetchone()[0]
            held = db.execute("SELECT count(*) FROM held").fetchone()[0]
        return dict(targets=sum(states.values()), pending=states.get("pending", 0),
                    witnesses=sum(states.get(s, 0) for s in ("witness", "settled", "manual")),
                    states=states, explicit=explicit, held=held, reviewed=summary["last"])


def store(db, refs, now, seen, *, issue_years=frozenset(), checked_coverage=False):
    """Use dates and adjacent coverage for ordering only. Never infer a capture."""

    new = 0
    for ref in refs:
        name, year = ref["hostname"], ref["year"]
        annual_params(name, year)
        explicit = int(any(loc["literal_web"] for loc in ref["origins"]))
        mask = ref["baseline_mask"] | ref["local_qualified_mask"]
        neighbors = sum(bool(mask & bit(y)) for y in (year-1, year+1))
        priority = 3 * int((name, year) in issue_years) + neighbors
        new += db.execute("""INSERT OR IGNORE INTO targets(hostname,year,explicit,state,created,first_seen,priority)
                            VALUES(?,?,?,'pending',?,?,?)""", (name, year, explicit, now, seen, priority)).rowcount
        target, old, state, previous = db.execute(
            "SELECT id,explicit,state,priority FROM targets WHERE hostname=? AND year=?", (name, year)).fetchone()
        if state == "covered" and checked_coverage:
            # This projection has just excluded both B and usable A. Restore
            # the previous status before deciding whether a stronger origin
            # can reopen it, even when the annual worker has not yet caught up.
            from .annual_fair import restore_uncovered
            restore_uncovered(db, (name, year))
            state = db.execute("SELECT state FROM targets WHERE id=?", (target,)).fetchone()[0]
        added = False
        for loc in ref["origins"]:
            inserted = db.execute("INSERT OR IGNORE INTO origins VALUES(?,?,?,?,?,?)",
                       (target, digest(loc["batch"]), digest(loc["review"]), integer(loc["line"], 1),
                        int(loc["literal_web"]), digest(loc["origin_sha256"]))).rowcount
            added = added or bool(inserted)
        stronger = explicit > old or previous % 8 < 3 <= priority
        # Replaying the same locator cannot clear a hold. Extra nearby years
        # improve scheduling but do not make this target year's evidence better.
        reopen = (added and state in ("superseded", "origin_review")) or (
            state == "directory_wait" and (stronger or (added and priority >= 3)))
        if stronger and added and state == "query_review":
            # Only revisit a retained parser failure. Access denials, malformed
            # redirects and completed negatives have the same network scope.
            result = db.execute("SELECT result FROM targets WHERE id=?", (target,)).fetchone()[0]
            reopen = bool(result and decode(result).get("reason") == "invalid_response")
        if explicit > old or priority > previous % 8 or reopen:
            db.execute("""UPDATE targets SET explicit=max(explicit,?),priority=priority-priority%8+max(priority%8,?),
                        state=CASE WHEN ? THEN 'pending' ELSE state END WHERE id=?""",
                       (explicit, priority, reopen, target))
    return new
