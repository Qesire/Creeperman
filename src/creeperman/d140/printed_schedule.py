"""Incremental issue review using the writer's existing proof and outbox."""
from contextlib import closing
from hashlib import sha256
from itertools import islice
from pathlib import Path
import sqlite3
import time

from . import checkpoint, edition_awards, portal, printed_sites, review_store
from .common import database, decode, fingerprint, require, sha, wire

REVIEW_PAGE = 4096
HINT_PAGE = 4096
DDL = """
CREATE TABLE IF NOT EXISTS printed(
  batch TEXT, version TEXT, recipe TEXT, status TEXT, next REAL, count INTEGER,
  approval TEXT, pending BLOB, PRIMARY KEY(batch,version,recipe));
CREATE INDEX IF NOT EXISTS printed_due ON printed(recipe,next);
CREATE INDEX IF NOT EXISTS printed_fresh ON printed(recipe,next) WHERE status='fresh';
CREATE INDEX IF NOT EXISTS printed_outbox ON printed(approval) WHERE pending IS NOT NULL;
CREATE TABLE IF NOT EXISTS printed_cursor(
  recipe TEXT, lane TEXT, last INTEGER, anchor TEXT, ceiling INTEGER,
  turn INTEGER DEFAULT 0, PRIMARY KEY(recipe,lane));
CREATE TABLE IF NOT EXISTS printed_origin_cursor(recipe TEXT PRIMARY KEY, last INTEGER, anchor TEXT);
CREATE TABLE IF NOT EXISTS printed_hints(
  recipe TEXT,batch TEXT,version TEXT,seq INTEGER,
  PRIMARY KEY(recipe,batch,version));
CREATE TABLE IF NOT EXISTS printed_blocked(
  hostname TEXT,year INTEGER,recipe TEXT,batch TEXT,version TEXT,
  PRIMARY KEY(hostname,year,recipe,batch,version)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS printed_blocked_by_receipt ON printed_blocked(recipe,batch,version);
CREATE INDEX IF NOT EXISTS printed_priority ON printed_hints(recipe,seq);
CREATE INDEX IF NOT EXISTS printed_retries ON printed(recipe,next) WHERE status NOT IN ('fresh','queued');
"""


def _prioritize(inbox, journal, followup, now, result):
    """Use the optional origin index once, then only new receipt ranges.

    Any explicit URL in the issue year outside covered A deserves a prompt
    original check. Neither a projection nor a first mention is proof.
    """
    recipe = printed_sites.RECIPE
    if followup is None or not Path(followup).is_file():
        return
    with portal.readonly(journal) as db:
        previous = db.execute("SELECT last,anchor FROM printed_origin_cursor WHERE recipe=?", (recipe,)).fetchone()
    with portal.readonly(inbox.path) as box:
        box.execute("ATTACH DATABASE ? AS annual", (Path(followup).resolve().as_uri()+"?mode=ro",))
        end, anchor = box.execute("SELECT last,anchor FROM annual.progress WHERE id=1").fetchone()
        if previous and previous[0] >= end:
            return
        require(checkpoint._anchor(box, end) == anchor, "different annual review history")
        if previous:
            require(checkpoint._anchor(box, previous[0]) == previous[1], "different annual cursor")
        ledger = inbox.root/"authority/ledger.sqlite"
        box.execute("ATTACH DATABASE ? AS ledger", (ledger.resolve().as_uri()+"?mode=ro",))
        view = box.execute("SELECT 1 FROM ledger.sqlite_master WHERE type='view' AND name='discovery_covered'")
        coverage = "discovery_covered" if view.fetchone() else "discovery_seen"
        # Walk the authenticated receipt sequence in bounded ranges. Seek
        # through the existing (batch,version) index only for issue receipts.
        # Never read the whole origins table to choose the first candidate.
        first = previous[0] if previous else 0
        end = box.execute("""SELECT max(rowid) FROM (
                        SELECT rowid FROM reviews WHERE rowid>? AND rowid<=?
                        ORDER BY rowid LIMIT ?)""", (first, end, HINT_PAGE)).fetchone()[0]
        if not end:
            return
        anchor = checkpoint._anchor(box, end)
        rows = box.execute(f"""SELECT r.batch_id,r.version,r.rowid
            FROM reviews r CROSS JOIN incoming i ON i.batch_id=r.batch_id
            WHERE r.rowid>? AND r.rowid<=? AND i.state='PROCESSED' AND i.result=r.result
              AND json_extract(i.entry,'$.task.format')='periodical'
              AND EXISTS (
                  SELECT 1 FROM annual.origins o CROSS JOIN annual.targets t ON t.id=o.target
                  WHERE o.batch=r.batch_id AND o.version=r.version AND o.literal=1
                    AND t.year=json_extract(i.entry,'$.task.edition.year')
                    AND NOT EXISTS (SELECT 1 FROM ledger.{coverage} s
                                     WHERE s.hostname=t.hostname AND s.year=t.year))
            ORDER BY r.rowid""", (first, end)).fetchall()
    with database(journal, write=True) as db:
        db.executemany("""INSERT OR IGNORE INTO printed VALUES(?,?,?,'queued',?,0,NULL,NULL)""",
                       ((b,v,recipe,now) for b,v,_ in rows))
        db.executemany("""INSERT OR IGNORE INTO printed_hints
                         SELECT recipe,batch,version,? FROM printed
                         WHERE recipe=? AND batch=? AND version=? AND status IN ('fresh','queued')""",
                       ((seq,recipe,b,v) for b,v,seq in rows))
        db.execute("INSERT OR REPLACE INTO printed_origin_cursor VALUES(?,?,?)", (recipe,end,anchor))
    result["hint_batches"] = len(rows)


def _reopen(inbox, journal, recipe, now):
    """Only reopen receipts skipped because a specific proof covered them."""
    with portal.readonly(inbox.root/"authority/ledger.sqlite") as ledger:
        if not ledger.execute("SELECT 1 FROM sqlite_master WHERE name='discovery_evidence_holds'").fetchone():
            return 0
        ledger.execute("ATTACH DATABASE ? AS flow", (Path(journal).resolve().as_uri()+"?mode=ro",))
        affected = ledger.execute("""SELECT DISTINCT b.batch,b.version
            FROM discovery_evidence_holds h CROSS JOIN flow.printed_blocked b
            WHERE b.hostname=h.hostname AND b.year=h.year AND b.recipe=?
              AND NOT EXISTS (SELECT 1 FROM discovery_covered c
                               WHERE c.hostname=b.hostname AND c.year=b.year)""", (recipe,)).fetchall()
    if not affected:
        return 0
    with database(journal, write=True) as db:
        return db.executemany("""UPDATE printed SET status='queued',next=?
            WHERE recipe=? AND batch=? AND version=? AND pending IS NULL
              AND status IN ('covered_or_unproven','submitted')""",
            ((now,recipe,b,v) for b,v in affected)).rowcount


def _schedule(inbox, journal, result, followup=None):
    """Advance live arrivals and historical receipts independently.

    The first pass starts with the newest page and one page of older work.
    Persist each cursor only with the work it creates. A new version or recipe
    gets its own row, without disturbing earlier decisions or retry deadlines.
    """
    recipe = printed_sites.RECIPE
    now = time.time()
    result["reopened"] = _reopen(inbox, journal, recipe, now)
    try:
        _prioritize(inbox, journal, followup, now, result)
    except (OSError, ValueError, TypeError, sqlite3.Error) as error:
        # A missing or incompatible annual projection never closes a receipt.
        result["hint_error"] = type(error).__name__
    with database(journal, write=True) as db, portal.readonly(inbox.path) as box:
        if not db.execute("SELECT 1 FROM printed_cursor WHERE recipe=?", (recipe,)).fetchone():
            cut = box.execute("""SELECT coalesce(max(rowid),0) FROM reviews
                            WHERE rowid <= (SELECT max(rowid) FROM reviews)-?""", (REVIEW_PAGE,)).fetchone()[0]
            db.executemany("INSERT INTO printed_cursor(recipe,lane,last,anchor,ceiling) VALUES(?,?,?,?,?)", (
                (recipe, "fresh", cut, checkpoint._anchor(box, cut), None),
                (recipe, "queued", 0, None, cut)))
        # Give each live receipt one fresh turn, then preserve FIFO seniority.
        db.execute("UPDATE printed SET status='queued' WHERE recipe=? AND status='fresh'", (recipe,))
        head = box.execute("SELECT coalesce(max(rowid),0) FROM reviews").fetchone()[0]
        for lane, last, anchor, ceiling in db.execute(
                "SELECT lane,last,anchor,ceiling FROM printed_cursor WHERE recipe=?", (recipe,)).fetchall():
            require(checkpoint._anchor(box, last) == anchor, "different printed review history")
            end = head if ceiling is None else ceiling
            if last < end:
                rows = box.execute("""SELECT r.rowid,r.batch_id,r.version,
                        i.result=r.result AND json_extract(i.entry,'$.task.format')='periodical'
                        AND json_extract(i.entry,'$.manifest.record_count')>0
                    FROM reviews r JOIN incoming i USING(batch_id)
                    WHERE r.rowid>? AND r.rowid<=? ORDER BY r.rowid LIMIT ?""",
                    (last, end, REVIEW_PAGE)).fetchall()
                require(rows, "missing printed review history")
                db.executemany("INSERT OR IGNORE INTO printed VALUES(?,?,?,?,?,0,NULL,NULL)",
                               ((b, v, recipe, lane, now) for _, b, v, eligible in rows if eligible))
                last = rows[-1][0]
                db.execute("UPDATE printed_cursor SET last=?,anchor=? WHERE recipe=? AND lane=?",
                           (last, checkpoint._anchor(box, last), recipe, lane))
                result["more_reviews"] |= last < end
            result[lane + "_cursor"] = last
        result["remaining"] = db.execute("SELECT count(*) FROM printed WHERE recipe=? AND next<=?",
                                         (recipe, now)).fetchone()[0]
    return now


def _rank(inbox, batch, version, segment):
    """Prefer literal fields, without warming cold packets for ordering.

    Only the current recipe has a mandatory literal_web_address role. Its
    absence in an authenticated parser stream avoids an unnecessary restore.
    Encoded strings and missing or mismatched streams go to the full reader.
    """
    try:
        files = review_store.sealed(inbox.root, batch, version)
        if files is not None:
            raw = files[1]
        else:
            path = inbox.root / "reviews" / batch / version / "parser.jsonl"
            if path.is_symlink() or not path.is_file():
                return 1
            raw = path.read_bytes()
        if sha256(raw).hexdigest() != segment:
            return 1
        n = raw.count(b"literal_web_address")
        if n:
            return 1 + n
        return int(printed_sites.RECIPE != "printed-site-v1" or b"\\u" in raw)
    except (ValueError, OSError, KeyError, TypeError):
        return 1


def _offers(inbox, journal, now, deadline, result):
    """Rotate hints, fresh work, FIFO history and retries, lending unused slots."""
    receipts = edition_awards.paths(inbox)
    order = (0,1,0,2,0,3)
    with database(journal, write=True) as db:
        turn, = db.execute("SELECT turn FROM printed_cursor WHERE recipe=? AND lane='queued'",
                                (printed_sites.RECIPE,)).fetchone()
        db.execute("UPDATE printed_cursor SET turn=? WHERE recipe=? AND lane='queued'",
                   ((turn+1)%len(order),printed_sites.RECIPE))
    order = order[turn:] + order[:turn]
    # A read snapshot prevents a just-requeued reservation from looping this turn.
    with portal.readonly(journal) as db:
        args = printed_sites.RECIPE, now
        direction = "DESC" if turn//2%2 else "ASC"
        lanes = [db.execute(f"""SELECT p.batch,p.version,p.approval FROM printed_hints h
                 CROSS JOIN printed p USING(recipe,batch,version) WHERE h.recipe=? AND p.next<=?
                 AND p.status IN ('fresh','queued') ORDER BY h.seq {direction}""", args)]
        lanes.extend(db.execute(f"""SELECT p.batch,p.version,p.approval FROM printed p
                  WHERE recipe=? AND next<=? AND status='{status}'
                  AND NOT EXISTS (SELECT 1 FROM printed_hints h WHERE h.recipe=p.recipe
                    AND h.batch=p.batch AND h.version=p.version) ORDER BY next,rowid""", args)
                  for status in ("fresh", "queued"))
        lanes.append(db.execute("""SELECT batch,version,approval FROM printed
                    WHERE recipe=? AND next<=? AND status NOT IN ('fresh','queued') ORDER BY next,rowid""", args))
        while time.monotonic() < deadline:
            pages = [list(islice(rows, n)) for rows,n in zip(lanes,(12,6,6,6))]
            if not any(pages):
                break
            groups = [[], [], [], []]
            empty = []
            with portal.readonly(inbox.path) as box:
                for lane, (group, page) in enumerate(zip(groups, pages)):
                    for b, v, key in page:
                        if time.monotonic() >= deadline:
                            break
                        # A mixed batch waits for its own immutable approval.
                        if key and not (receipts/key/"settled.json").is_file():
                            result["remaining"] -= 1
                            continue
                        row = box.execute("""SELECT json_extract(i.entry,'$.manifest.segment.sha256')
                            FROM incoming i JOIN reviews r USING(batch_id)
                            WHERE i.batch_id=? AND r.version=? AND i.state='PROCESSED' AND i.result=r.result""",
                            (b, v)).fetchone()
                        if not row:
                            result["remaining"] -= 1
                            continue
                        # Hinted packets go straight to the full, authenticated
                        # reader, avoiding a second decompression just to sort.
                        strength = 1 if lane == 0 else _rank(inbox, b, v, row[0])
                        if strength:
                            group.append((strength, b, v))
                        else:
                            empty.append((b, v, printed_sites.RECIPE))
            if empty:
                with database(journal, write=True) as out:
                    out.executemany("""UPDATE printed SET status='covered_or_unproven',next=1e30
                        WHERE batch=? AND version=? AND recipe=?""", empty)
                result["checked"] += len(empty)
                result["no_web"] += len(empty)
            groups[1].sort(key=lambda r: -r[0])
            while any(groups):
                for lane in order:
                    group = groups[lane]
                    if group:
                        _, b, v = group.pop(0)
                        result["offered"][lane] += 1
                        yield b, v


class _Published:
    """Probe A by its primary key instead of loading the whole ledger per turn."""
    def __init__(self, db):
        self.db = db
        self.covered = set()
        current = db.execute("SELECT 1 FROM sqlite_master WHERE type='view' AND name='discovery_covered'").fetchone()
        self.source = "discovery_covered" if current else "discovery_seen"

    def __contains__(self, key):
        if self.db.execute("SELECT 1 FROM " + self.source + " WHERE year=? AND hostname=?", key).fetchone():
            self.covered.add(key)
            return True
        return False


def submit(inbox, context, frozen, followup, journal, approved, *, limit, seconds):
    """Use the edition service's existing journal and single-writer outbox.

    Processing is per immutable receipt version. Drain an interrupted outbox
    before compiling new plans, including after an updated rule release.
    An optional annual projection changes only the order of original checks.
    """
    from .common import save
    deadline = time.monotonic() + seconds
    with database(journal, schema=DDL) as db:
        waiting = db.execute("SELECT approval,pending FROM printed WHERE pending IS NOT NULL").fetchall()
    def flush(key, plan):
        require(fingerprint(plan) == key and plan["freeze"] == frozen
                and sha(inbox.root/"authority/frozen.json") == frozen, "changed edition outbox")
        save(approved/(key+".json"),plan)
        with database(journal,write=True) as db:
            db.execute("UPDATE printed SET pending=NULL WHERE approval=? AND pending IS NOT NULL", (key,))
    for key, raw in waiting:
        flush(key, decode(raw))
    result = dict(more_reviews=False, checked=0, no_web=0, entries=0, approvals=0,
                  retried=len(waiting), errors={}, hint_batches=0, offered=[0,0,0,0])
    now = _schedule(inbox, journal, result, followup)
    if not result["remaining"]:
        return result
    pending = list(edition_awards._pending(inbox,approved))
    reserved = set()
    for path in pending:
        proposal=edition_awards._read_request(path)
        spec = proposal["spec"]
        reserved.update((year, e["selector"]["hostname"]) for year in spec.get("issue_years", [spec["edition_year"]])
                        for e in proposal["entries"])
    # Observe A after the outbox: a concurrent settlement cannot vanish from both.
    room = max(0, limit - len(pending))
    if not room:
        return result
    with closing(_offers(inbox, journal, now, deadline, result)) as offers:
        for b, v in offers:
            if time.monotonic() >= deadline:
                break
            blocked = None
            try:
                item=edition_awards.packet(inbox,b,v)
                with portal.readonly(inbox.root/"authority/ledger.sqlite") as db:
                    prior = _Published(db)
                    plan=printed_sites.compile_plan(item,context,frozen,prior)
                    blocked = prior.covered
                status="submitted" if plan else "covered_or_unproven"
                due=1e30
                if plan and reserved:
                    year = plan["spec"]["edition_year"]
                    keep = [e for e in plan["entries"] if (year, e["selector"]["hostname"]) not in reserved]
                    if len(keep) != len(plan["entries"]):
                        # Pending is temporary. Another request may be held rather than credited.
                        status, due = "awaiting_approval", 0
                        plan = dict(plan, entries=keep) if keep else None
                        if plan:
                            edition_awards.decisions(item, plan, context, frozen)
            except (ValueError,KeyError,TypeError,OSError,AttributeError,IndexError) as exc:
                status=type(exc).__name__
                result["errors"][status]=result["errors"].get(status,0)+1
                plan=None
                due=time.time()+3600
            result["checked"]+=1
            key=fingerprint(plan) if plan else None
            count=len(plan["entries"]) if plan else 0
            with database(journal,write=True) as db:
                if blocked is not None:
                    db.execute("DELETE FROM printed_blocked WHERE recipe=? AND batch=? AND version=?",
                               (printed_sites.RECIPE,b,v))
                    db.executemany("INSERT INTO printed_blocked VALUES(?,?,?,?,?)",
                                   ((h,y,printed_sites.RECIPE,b,v) for y,h in blocked))
                db.execute("INSERT OR REPLACE INTO printed VALUES(?,?,?,?,?,?,?,?)",
                           (b,v,printed_sites.RECIPE,status,due,count,key,wire(plan) if plan else None))
                db.execute("DELETE FROM printed_hints WHERE recipe=? AND batch=? AND version=?",
                           (printed_sites.RECIPE,b,v))
            if plan:
                flush(key,plan)
                reserved.update((plan["spec"]["edition_year"],e["selector"]["hostname"]) for e in plan["entries"])
                result["approvals"]+=1
                result["entries"]+=count
                if result["approvals"] >= room:
                    break
    result["remaining"]-=result["checked"]
    return result


def run(home):
    """One bounded turn under the regular edition timer. No network or A writes."""
    from pathlib import Path
    from types import SimpleNamespace
    from .. import source_review
    from ..locking import collector_lock
    from . import cloud, local
    from .common import save

    cfg=decode(Path("controller.json").read_bytes())
    ctl=cfg["controller"]
    root=Path(cfg["state"])
    approved=Path(ctl["status"]).parent/"edition-approved"
    freeze=root/"authority/frozen.json"
    pin=sha(freeze)
    binding=decode(freeze.read_bytes())
    inbox=SimpleNamespace(root=root,path=root/"inbox.sqlite",kind=cfg["data_kind"])
    require(inbox.kind=="recorded" and approved.is_dir() and not approved.is_symlink()
            and (root/"WRITER").is_file(),"unbound publication service")
    settings=local._configuration(inbox,cloud.settings(root,Path(ctl["baseline"]),inbox.kind))
    with collector_lock(home/"automation"), closing(source_review.ReviewContext(
            settings,Path.cwd(),home/"cache")) as ctx:
        require(not ctx.diagnostics and ctx.policy_sha256==binding["policy_sha256"]
                and ctx.binding==binding["authority"] and ctx.rule_version==binding["rule_version"],
                "unbound review context")
        result=submit(inbox,ctx,pin,root.parent/"annual/followup.sqlite",home/"flow.sqlite",approved,
                      limit=ctl.get("group",24),seconds=40)
        save(home/"printed-status.json",dict(at=time.time(),recipe=printed_sites.RECIPE,**result),replace=True)
        return result
