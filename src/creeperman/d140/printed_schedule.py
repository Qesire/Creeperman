"""Incremental issue review using the writer's existing proof and outbox."""
from contextlib import closing, contextmanager, ExitStack
from hashlib import sha256
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import sqlite3
import time

from . import checkpoint, edition_awards, policies, portal, printed_sites, review_store
from .common import database, decode, fingerprint, require, sha, wire

REVIEW_PAGE = 4096
HINT_PAGE = 4096
SLICE = 128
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
CREATE TABLE IF NOT EXISTS printed_held(
  recipe TEXT,batch TEXT,version TEXT,year INTEGER,hostname TEXT,approval TEXT,
  PRIMARY KEY(recipe,batch,version,year,hostname)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS printed_priority ON printed_hints(recipe,seq);
CREATE INDEX IF NOT EXISTS printed_retries ON printed(recipe,next) WHERE status NOT IN ('fresh','queued');
"""


def _prioritize(inbox, journal, followup, now, result, *, size=HINT_PAGE, deadline=None):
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
        if deadline is not None:
            # An optional join must not monopolize an entire receipt turn.
            box.set_progress_handler(lambda: int(time.monotonic() >= deadline), 4096)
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
                        ORDER BY rowid LIMIT ?)""", (first, end, size)).fetchone()[0]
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
    result["hint_batches"] += len(rows)
    return end


def _reopen(inbox, journal, recipe, now):
    """Only reopen receipts skipped because a specific proof covered them."""
    with portal.readonly(inbox.root/"authority/ledger.sqlite") as ledger:
        if not ledger.execute("SELECT 1 FROM sqlite_master WHERE name='discovery_evidence_holds'").fetchone():
            return 0
        ledger.execute("ATTACH DATABASE ? AS flow", (Path(journal).resolve().as_uri()+"?mode=ro",))
        affected = ledger.execute("""SELECT DISTINCT b.batch,b.version
            FROM discovery_evidence_holds h CROSS JOIN flow.printed_blocked b
            CROSS JOIN flow.printed p
            WHERE b.hostname=h.hostname AND b.year=h.year AND b.recipe=?
              AND (p.batch,p.version,p.recipe)=(b.batch,b.version,b.recipe)
              AND p.status IN ('covered_or_unproven','submitted') AND p.pending IS NULL
              AND NOT EXISTS (SELECT 1 FROM discovery_covered c
                               WHERE c.hostname=b.hostname AND c.year=b.year)
            LIMIT ?""", (recipe,SLICE)).fetchall()
    if not affected:
        return 0
    with database(journal, write=True) as db:
        return db.executemany("""UPDATE printed SET status='queued',next=?
            WHERE recipe=? AND batch=? AND version=? AND pending IS NULL
              AND status IN ('covered_or_unproven','submitted')""",
            ((now,recipe,b,v) for b,v in affected)).rowcount


@contextmanager
def _timed(result, name):
    start = time.monotonic()
    try:
        yield
    finally:
        costs = result.setdefault("seconds", {})
        costs[name] = round(costs.get(name, 0) + time.monotonic() - start, 6)


def _cursors(db, box, recipe):
    rows = db.execute("""SELECT lane,last,anchor,ceiling FROM printed_cursor
                       WHERE recipe=? ORDER BY lane""", (recipe,)).fetchall()
    require(not rows or [r[0] for r in rows] == ["fresh", "queued"], "missing printed cursor")
    for _, last, anchor, _ in rows:
        require(checkpoint._anchor(box, last) == anchor, "different printed review history")
    return rows


def _schedule(inbox, journal, result, followup=None, *, deadline):
    """Interleave short, independently committed receipt pages and optional hints."""
    recipe = printed_sites.RECIPE
    now = time.time()
    if time.monotonic() >= deadline:
        result["maintenance_deferred"] = True
        return now
    with _timed(result, "reopen"):
        result["reopened"] = _reopen(inbox, journal, recipe, now)
    with database(journal, write=True) as db, portal.readonly(inbox.path) as box:
        head = box.execute("SELECT coalesce(max(rowid),0) FROM reviews").fetchone()[0]
        cursors = _cursors(db, box, recipe)
        if not cursors:
            cut = box.execute("""SELECT coalesce(max(rowid),0) FROM reviews
                             WHERE rowid <= ?""", (head-REVIEW_PAGE,)).fetchone()[0]
            db.executemany("INSERT INTO printed_cursor(recipe,lane,last,anchor,ceiling) VALUES(?,?,?,?,?)", (
                (recipe, "fresh", cut, checkpoint._anchor(box, cut), None),
                (recipe, "queued", 0, None, cut)))
            cursors = _cursors(db, box, recipe)
        db.execute("UPDATE printed SET status='queued' WHERE recipe=? AND status='fresh'", (recipe,))
    lanes = {lane: (last, head if ceiling is None else ceiling, REVIEW_PAGE)
             for lane,last,_,ceiling in cursors}
    hints = HINT_PAGE if followup else 0
    while time.monotonic() < deadline:
        for lane, (last,end,left) in lanes.items():
            if last >= end or not left or time.monotonic() >= deadline:
                continue
            with _timed(result, "intake"), portal.readonly(inbox.path) as box:
                rows = box.execute("""SELECT r.rowid,r.batch_id,r.version,
                         i.state='PROCESSED' AND i.result=r.result AND json_extract(i.entry,'$.task.format')='periodical'
                         AND json_extract(i.entry,'$.manifest.record_count')>0
                    FROM reviews r JOIN incoming i USING(batch_id)
                    WHERE r.rowid>? AND r.rowid<=? ORDER BY r.rowid LIMIT ?""",
                    (last, end, min(left,SLICE))).fetchall()
                require(rows, "missing printed review history")
                last = rows[-1][0]
                with database(journal,write=True) as db:
                    db.executemany("INSERT OR IGNORE INTO printed VALUES(?,?,?,?,?,0,NULL,NULL)",
                                   ((b,v,recipe,lane,now) for _,b,v,eligible in rows if eligible))
                    db.execute("UPDATE printed_cursor SET last=?,anchor=? WHERE recipe=? AND lane=?",
                               (last, checkpoint._anchor(box,last), recipe, lane))
                lanes[lane] = last,end,left-len(rows)
        if hints and time.monotonic() < deadline:
            try:
                with _timed(result, "hints"):
                    end = _prioritize(inbox, journal, followup, now, result,
                                      size=min(hints,SLICE),deadline=deadline)
                hints = max(0,hints-SLICE) if end else 0
            except (OSError, ValueError, TypeError, sqlite3.Error) as error:
                # A missing or incompatible projection never closes a receipt.
                if getattr(error,"sqlite_errorcode",None) == sqlite3.SQLITE_INTERRUPT:
                    result["maintenance_deferred"] = True
                else:
                    result["hint_error"] = type(error).__name__
                hints = 0
        if not hints and not any(last < end and left for last,end,left in lanes.values()):
            break
    for lane, (last,end,_) in lanes.items():
        result[lane+"_cursor"] = last
        result["more_reviews"] |= last < end
    with portal.readonly(journal) as db:
        result["remaining"] = db.execute("SELECT count(*) FROM printed WHERE recipe=? AND next<=?",
                                         (recipe,now)).fetchone()[0]
    return now


def _rank(inbox, batch, version, segment, ready):
    """A verified absence can skip restore. Reuse the cold bytes on a hit."""
    try:
        _, paths = review_store._paths(inbox.root, batch, version)
        path = paths[1]
        if path.is_file() and not path.is_symlink():
            raw = path.read_bytes()
        else:
            files = review_store.sealed(inbox.root, batch, version)
            if files is None:
                return True
            raw = files[1]
            ready["files"] = files
        return (sha256(raw).hexdigest() != segment or printed_sites.RECIPE != "printed-site-v1"
                or b"literal_web_address" in raw or b"\\u" in raw)
    except (ValueError, OSError, KeyError, TypeError, review_store.zstd.ZstdError):
        return True


@contextmanager
def _packet(inbox, batch, version, files):
    if files is None:
        yield edition_awards.packet(inbox,batch,version)
        return
    # Restore only a transient copy. packet() still authenticates the actual
    # PROCESSED inbox receipt, both byte streams and the shared policy pin.
    with TemporaryDirectory(prefix="printed-") as tmp:
        copy = SimpleNamespace(root=Path(tmp), path=inbox.path, kind=inbox.kind)
        folder, targets = review_store._paths(copy.root,batch,version)
        folder.mkdir(parents=True)
        for path,data in zip(targets,files,strict=True):
            path.write_bytes(data)
        prepared = decode(files[0])
        if "full_sha256" in prepared:
            policy = policies.reference(inbox.root/"policies",prepared["review"]["policy_sha256"])
            require(not policy.is_symlink() and policy.is_file(),"missing policy pool")
            (copy.root/"policies").mkdir()
            (copy.root/"policies"/policy.name).write_bytes(policy.read_bytes())
        yield edition_awards.packet(copy,batch,version)


def _held(approved, key, batch, version):
    """Only a matching terminal hold can release the rest of this receipt."""
    marker = approved.parent/"edition-held"/(key+".json")
    if not marker.is_file():
        return None
    require(not marker.is_symlink(), "invalid hold")
    held = decode(marker.read_bytes())
    require(held.get("approval")==key and held.get("state")=="blocked", "unbound hold")
    plan = edition_awards._read_request(approved/(key+".json"))
    require((plan["batch"], plan["version"]) == (batch,version)
            and plan["spec"]["entry_relation"]=="printed_website_address", "foreign hold")
    return {(plan["spec"]["edition_year"], e["selector"]["hostname"]) for e in plan["entries"]}


def _offers(inbox, journal, now, deadline, result, *, approved=None, ready=None):
    """One receipt at a time. Never decode another lane before yielding a hint."""
    receipts = edition_awards.paths(inbox)
    ready = {} if ready is None else ready
    order = (0,1,0,2,0,3)
    with database(journal, write=True) as db:
        turn, = db.execute("SELECT turn FROM printed_cursor WHERE recipe=? AND lane='queued'",
                                (printed_sites.RECIPE,)).fetchone()
        db.execute("UPDATE printed_cursor SET turn=? WHERE recipe=? AND lane='queued'",
                   ((turn+1)%len(order),printed_sites.RECIPE))
    # Start each cycle by lending a vacant hint slot to the oldest receipt.
    # The next single-slot turn still starts on fresh arrivals.
    order = order[turn:] + order[:turn] if turn else (0,2,0,1,0,3)
    with portal.readonly(journal) as db, portal.readonly(inbox.path) as box:
        # Keep only the journal snapshot across offers. Reuse a read-only
        # connection with a fresh inbox snapshot for each version lookup.
        box.rollback()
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
        active = set(range(len(lanes)))
        empty = []
        def flush():
            if empty:
                with database(journal,write=True) as out:
                    out.executemany("""UPDATE printed SET status='covered_or_unproven',next=1e30
                            WHERE batch=? AND version=? AND recipe=?""", empty)
                result["checked"] += len(empty)
                result["no_web"] += len(empty)
                empty.clear()
        try:
            while active and time.monotonic() < deadline:
                for lane in order:
                    if lane not in active or time.monotonic() >= deadline:
                        continue
                    job = next(lanes[lane], None)
                    if job is None:
                        active.remove(lane)
                        continue
                    b,v,key = job
                    ready.clear()
                    if key and not (receipts/key/"settled.json").is_file():
                        try:
                            rejected = _held(approved,key,b,v) if approved else None
                        except (OSError,ValueError,KeyError,TypeError):
                            result["invalid_hold"] = result.get("invalid_hold",0)+1
                            rejected = None
                        if not rejected:
                            result["remaining"] -= 1
                            continue
                        # Persist before replacing printed.approval. Otherwise a
                        # third, still-pending reservation can revive held rows.
                        with database(journal,write=True) as out:
                            out.executemany("INSERT OR IGNORE INTO printed_held VALUES(?,?,?,?,?,?)",
                                ((printed_sites.RECIPE,b,v,y,h,key) for y,h in rejected))
                        ready["held"] = rejected
                    row = box.execute("""SELECT json_extract(i.entry,'$.manifest.segment.sha256')
                        FROM incoming i JOIN reviews r USING(batch_id)
                        WHERE i.batch_id=? AND r.version=? AND i.state='PROCESSED' AND i.result=r.result""",
                        (b,v)).fetchone()
                    if not row:
                        result["remaining"] -= 1
                        continue
                    if lane != 0:
                        with _timed(result,"screen"):
                            candidate = _rank(inbox,b,v,row[0],ready)
                        if not candidate:
                            empty.append((b,v,printed_sites.RECIPE))
                            if len(empty) >= 16:
                                flush()
                            continue
                    if time.monotonic() >= deadline:
                        return
                    ready.setdefault("held",set()).update(map(tuple,db.execute(
                        "SELECT year,hostname FROM printed_held WHERE recipe=? AND batch=? AND version=?",
                        (printed_sites.RECIPE,b,v))))
                    result["offered"][lane] += 1
                    yield b,v
        finally:
            flush()


class _Published:
    """Probe A by its primary key instead of loading the whole ledger per turn."""
    def __init__(self, db, held=()):
        self.db = db
        self.held = held
        self.covered = set()
        current = db.execute("SELECT 1 FROM sqlite_master WHERE type='view' AND name='discovery_covered'").fetchone()
        self.source = "discovery_covered" if current else "discovery_seen"

    def __contains__(self, key):
        if self.db.execute("SELECT 1 FROM " + self.source + " WHERE year=? AND hostname=?", key).fetchone():
            self.covered.add(key)
            return True
        # Suppression is local to this immutable receipt. It never
        # establishes coverage for another version or source.
        return key in self.held


def submit(inbox, context, frozen, followup, journal, approved, *, limit, seconds, progress=None):
    """Drain durable intents, favor ready receipts, and maintain both cursors."""
    from .common import save
    start = time.monotonic()
    deadline = start + seconds
    recipe = printed_sites.RECIPE
    result = dict(more_reviews=False, checked=0, no_web=0, entries=0, approvals=0,
                  retried=0, errors={}, hint_batches=0, offered=[0,0,0,0], seconds={}, held_keys=0)
    def flush(key, plan):
        require(fingerprint(plan) == key and plan["freeze"] == frozen
                and sha(inbox.root/"authority/frozen.json") == frozen, "changed edition outbox")
        save(approved/(key+".json"),plan)
        with database(journal,write=True) as db:
            db.execute("UPDATE printed SET pending=NULL WHERE approval=? AND pending IS NOT NULL", (key,))
    with _timed(result,"outbox"):
        with database(journal, schema=DDL) as db:
            waiting = db.execute("SELECT approval,pending FROM printed WHERE pending IS NOT NULL").fetchall()
        for key, raw in waiting:
            flush(key, decode(raw))
            result["retried"] += 1
    now = time.time()
    with portal.readonly(journal) as db, portal.readonly(inbox.path) as box:
        existing = _cursors(db,box,recipe)
        result["remaining"] = db.execute("SELECT count(*) FROM printed WHERE recipe=? AND next<=?",
                                         (recipe,now)).fetchone()[0]
    # A busy turn serves the existing queue first. On startup, discover work
    # first. Neither historical scan may consume an entire review interval.
    busy = bool(existing and result["remaining"])
    reserve = max(0,deadline-time.monotonic())/5
    if not busy:
        if progress:
            progress("intake")
        now = _schedule(inbox,journal,result,followup,deadline=time.monotonic()+reserve)
    review_end = deadline-reserve if busy else deadline
    reserved = set()
    room = 0
    if result["remaining"] and time.monotonic() < review_end:
        if progress:
            progress("reservations")
        with _timed(result,"reservations"):
            # At capacity there is no reason to decode the entire outbox.
            pending = list(islice(edition_awards._pending(inbox,approved),limit))
            room = limit - len(pending)
            if room:
                for path in pending:
                    proposal = edition_awards._read_request(path)
                    spec = proposal["spec"]
                    reserved.update((year,e["selector"]["hostname"])
                                    for year in spec.get("issue_years",[spec["edition_year"]])
                                    for e in proposal["entries"])
    if room and time.monotonic() < review_end:
        if progress:
            progress("review")
        ready = {}
        with closing(_offers(inbox,journal,now,review_end,result,approved=approved,ready=ready)) as offers:
            for b,v in offers:
                blocked = None
                result["held_keys"] += len(ready["held"])
                try:
                    with ExitStack() as stack:
                        with _timed(result,"packet"):
                            item = stack.enter_context(_packet(inbox,b,v,ready.pop("files",None)))
                            item["_directory_rows"] = {}
                        with _timed(result,"compile"), portal.readonly(inbox.root/"authority/ledger.sqlite") as db:
                            prior = _Published(db,ready["held"])
                            plan = printed_sites.compile_plan(item,context,frozen,prior)
                            blocked = prior.covered
                        status = "submitted" if plan else "covered_or_unproven"
                        due = 1e30
                        if plan and reserved:
                            year = plan["spec"]["edition_year"]
                            keep = [e for e in plan["entries"] if (year,e["selector"]["hostname"]) not in reserved]
                            if len(keep) != len(plan["entries"]):
                                status, due = "awaiting_approval", 0
                                plan = dict(plan,entries=keep) if keep else None
                                if plan:
                                    with _timed(result,"subset"):
                                        edition_awards.decisions(item,plan,context,frozen)
                except (ValueError,KeyError,TypeError,OSError,AttributeError,IndexError,
                        review_store.zstd.ZstdError) as exc:
                    status = type(exc).__name__
                    result["errors"][status] = result["errors"].get(status,0)+1
                    plan = None
                    due = time.time()+3600
                result["checked"] += 1
                with _timed(result,"publish"):
                    key = fingerprint(plan) if plan else None
                    count = len(plan["entries"]) if plan else 0
                    with database(journal,write=True) as db:
                        if blocked is not None:
                            db.execute("DELETE FROM printed_blocked WHERE recipe=? AND batch=? AND version=?",
                                       (recipe,b,v))
                            db.executemany("INSERT INTO printed_blocked VALUES(?,?,?,?,?)",
                                           ((h,y,recipe,b,v) for y,h in blocked))
                        db.execute("INSERT OR REPLACE INTO printed VALUES(?,?,?,?,?,?,?,?)",
                                   (b,v,recipe,status,due,count,key,wire(plan) if plan else None))
                        db.execute("DELETE FROM printed_hints WHERE recipe=? AND batch=? AND version=?",
                                   (recipe,b,v))
                    if plan:
                        flush(key,plan)
                        reserved.update((plan["spec"]["edition_year"],e["selector"]["hostname"])
                                        for e in plan["entries"])
                        result["approvals"] += 1
                        result["entries"] += count
                        if result["approvals"] >= room:
                            break
    result["remaining"] -= result["checked"]
    if busy:
        if progress:
            progress("intake")
        _schedule(inbox,journal,result,followup,deadline=min(deadline,time.monotonic()+reserve))
    result["seconds"]["total"] = round(time.monotonic()-start,6)
    result["deadline_reached"] = time.monotonic() >= deadline
    return result


def run(home):
    """One bounded turn under the regular edition timer. No network or A writes."""
    start = time.monotonic()
    from .. import source_review
    from ..locking import collector_lock
    from . import cloud, local
    from .common import save

    def progress(stage):
        print("periodical",stage,round(time.monotonic()-start,3),flush=True)
    progress("setup")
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
        setup = time.monotonic()-start
        progress("outbox")
        result=submit(inbox,ctx,pin,root.parent/"annual/followup.sqlite",home/"flow.sqlite",approved,
                      limit=ctl.get("group",24),seconds=max(0,40-setup),progress=progress)
        result["seconds"]["setup"] = round(setup,6)
        result["seconds"]["run"] = round(time.monotonic()-start,6)
        save(home/"printed-status.json",dict(at=time.time(),recipe=printed_sites.RECIPE,**result),replace=True)
        return result
