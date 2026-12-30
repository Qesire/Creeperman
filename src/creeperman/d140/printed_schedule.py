"""Incremental issue review using the writer's existing proof and outbox."""
from contextlib import closing
from hashlib import sha256
from itertools import islice
import time

from . import checkpoint, edition_awards, portal, printed_sites, review_store
from .common import database, decode, fingerprint, require, sha, wire

REVIEW_PAGE = 4096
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
"""


def _schedule(inbox, journal, result):
    """Advance live arrivals and historical receipts independently.

    The first pass starts with the newest page and one page of older work.
    Persist each cursor only with the work it creates. A new version or recipe
    gets its own row, without disturbing earlier decisions or retry deadlines.
    """
    recipe = printed_sites.RECIPE
    now = time.time()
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
    """Alternate fresh work with older work and due retries in bounded groups."""
    receipts = edition_awards.paths(inbox)
    with database(journal, write=True) as db:
        old_first, = db.execute("SELECT turn FROM printed_cursor WHERE recipe=? AND lane='queued'",
                                (printed_sites.RECIPE,)).fetchone()
        db.execute("UPDATE printed_cursor SET turn=1-turn WHERE recipe=? AND lane='queued'",
                   (printed_sites.RECIPE,))
    # A read snapshot prevents a just-requeued reservation from looping this turn.
    with portal.readonly(journal) as db:
        lanes = [db.execute(f"""SELECT batch,version,approval FROM printed
                  WHERE recipe=? AND next<=? AND status{op}'fresh' ORDER BY next,rowid""",
                  (printed_sites.RECIPE, now)) for op in ("=", "<>")]
        while time.monotonic() < deadline:
            pages = [list(islice(rows, 12)) for rows in lanes]
            if not any(pages):
                break
            groups = [[], []]
            empty = []
            with portal.readonly(inbox.path) as box:
                for group, page in zip(groups, pages):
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
                        strength = _rank(inbox, b, v, row[0])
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
            if old_first:
                groups.reverse()
            for group in groups:
                # Even when only a single approval fits, rotate an oldest
                # receipt ahead of high-volume packets on alternate turns.
                oldest = group.pop(0) if old_first and group else None
                group.sort(key=lambda r: r[0])
                if oldest:
                    group.append(oldest)
            while any(groups):
                for group in groups:
                    if group:
                        _, b, v = group.pop()
                        yield b, v


class _Published:
    """Probe A by its primary key instead of loading the whole ledger per turn."""
    def __init__(self, db):
        self.db = db

    def __contains__(self, key):
        return self.db.execute("SELECT 1 FROM discovery_seen WHERE year=? AND hostname=?", key).fetchone() is not None


def submit(inbox, context, frozen, followup, journal, approved, *, limit, seconds):
    """Use the edition service's existing journal and single-writer outbox.

    Processing is per immutable receipt version. Drain an interrupted outbox
    before compiling new plans, including after an updated rule release.
    Keep the followup parameter for callers using the previous timer API.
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
                  retried=len(waiting), errors={})
    now = _schedule(inbox, journal, result)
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
            try:
                item=edition_awards.packet(inbox,b,v)
                with portal.readonly(inbox.root/"authority/ledger.sqlite") as db:
                    plan=printed_sites.compile_plan(item,context,frozen,_Published(db))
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
                db.execute("INSERT OR REPLACE INTO printed VALUES(?,?,?,?,?,?,?,?)",
                           (b,v,printed_sites.RECIPE,status,due,count,key,wire(plan) if plan else None))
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
        result=submit(inbox,ctx,pin,None,home/"flow.sqlite",approved,
                      limit=ctl.get("group",24),seconds=40)
        save(home/"printed-status.json",dict(at=time.time(),recipe=printed_sites.RECIPE,**result),replace=True)
        return result
