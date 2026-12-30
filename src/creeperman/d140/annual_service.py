"""Asynchronous annual verification; blocking provider I/O owns no SQLite transaction."""
from __future__ import annotations

import shutil
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

from .. import annual, cdx
from ..runtime_resources import available_memory
from . import annual_fair, annual_http, annual_queue, annual_signals, portal, probe, resources
from .common import MIB, database, decode, require, wire


class Disposition(Exception):
    pass


def check_current(q, row, locator, *, before_request=False):
    pending = None
    with portal.readonly(q.root / "authority/ledger.sqlite") as ledger:
        source = annual_fair.coverage_source(ledger)
        key = row["hostname"], row["year"]
        if ledger.execute(f"SELECT 1 FROM {source} WHERE hostname=? AND year=?", key).fetchone():
            raise Disposition("covered")
        if before_request and source == "discovery_covered":
            pending = ledger.execute("""
                SELECT s.first_batch, max(e.revision) FROM discovery_seen s
                JOIN discovery_policy_meta m ON m.key='source_settlement:published_revision'
                LEFT JOIN source_reviewed_publication_batches p ON p.batch_id=s.first_batch
                LEFT JOIN discovery_evidence_events e ON e.hostname=s.hostname AND e.year=s.year
                  AND e.revision>CAST(m.value AS INTEGER)
                WHERE s.hostname=? AND s.year=? AND (p.revision IS NULL OR p.revision>CAST(m.value AS INTEGER)
                    OR e.revision IS NOT NULL) GROUP BY s.first_batch""", key).fetchone()
    with portal.readonly(q.root / "inbox.sqlite") as box:
        if not box.execute("""SELECT 1 FROM incoming WHERE batch_id=? AND state='PROCESSED'
                          AND json_extract(result,'$.review_version')=?""",
                           (locator["batch"], locator["version"])).fetchone():
            raise Disposition("superseded")
    return list(pending) if pending else None


def run_one(q, window, row, locator):
    result, due, increment = None, 0, 1
    prior = decode(row["result"]) if row["result"] else {}
    direct = publication = None

    def before():
        nonlocal direct, publication
        publication = check_current(q, row, locator, before_request=True)
        now = window.clock()
        # One turn for the same unpublished receipt, even after restart.
        if publication and publication != prior.get("publication"):
            raise annual_http.Wait("publication_pending", now + 10)
        direct = annual_fair.printed_turn(q, row, now)
        if direct:
            raise annual_http.Wait("direct_review", now + 120)

    try:
        if not locator:
            raise Disposition("superseded")
        check_current(q, row, locator)
        # Do not spend on a forged or stale pointer, even if it refers to a
        # real processed batch. Reproduce the exact parser record and year.
        try:
            q.prove_before_spend(row, locator)
        except (ValueError, KeyError, TypeError, AttributeError, FileNotFoundError):
            raise Disposition("origin_review") from None
        result = window.query(row, locator, before)
        check_current(q, row, locator)
        state = "witness" if "first_witness" in result else "empty"
    except Disposition as stop:
        state, increment = str(stop), 0
    except annual_http.Wait as stop:
        state, due, increment = "pending", stop.due, 0
        result = dict(reason=str(stop))
    except annual.Unfinished as stop:
        reason = str(stop)
        state = "pending"
        if annual_fair.requires_review(reason):
            state = "query_review"
        else:
            control = window.ready()
            # A transient failure delays its own target. Service-wide floors
            # and real pressure are tracked separately in the HTTP ledger.
            due = max(control["next_epoch"], window.clock() + max(control["delay"], control["duration"] or 0)
                      * 2 ** min(row["attempts"], 8))
            if row["attempts"] >= 3:
                due = max(due, window.clock() + min(21600, 300 * 2 ** min(7, row["attempts"]-3)))
        result = dict(reason=reason.partition(":")[0][:96])
    if state == "pending":
        # A service cooldown between page attempts cannot extend the
        # grace period of an unchanged, stalled local review.
        deferred = direct or prior.get("direct_review")
        if deferred:
            result["direct_review"] = deferred
        if publication:
            result["publication"] = publication
    with database(q.path, write=True) as db:
        covered = db.execute("SELECT 1 FROM targets WHERE id=? AND state='covered'", (row["id"],)).fetchone()
        if covered or state == "covered":
            key = row["hostname"], row["year"]
            if not covered:
                require(annual_fair.cover_targets(db, [key]), "annual target status conflict")
            # A direct settlement may win while the final page is in flight.
            # Keep the paid result for a subsequent hold, without another query.
            if result and result.get("query_scope_complete"):
                restored = "witness" if "first_witness" in result else "empty"
                db.execute(annual_fair.COVERAGE_PRIOR)
                db.execute("INSERT OR REPLACE INTO coverage_prior VALUES(?,?,?)", (*key, restored))
                db.execute("UPDATE targets SET attempts=attempts+1,result=? WHERE id=?",
                           (wire(result), row["id"]))
            return "covered"
        require(db.execute("""UPDATE targets SET state=?,due=?,attempts=attempts+?,result=?
                    WHERE id=? AND state='pending'""",
                    (state, due, increment, wire(result) if result is not None else None, row["id"])).rowcount,
                "annual target status conflict")
    return state


def prepare(controller, stack):
    q = annual_queue.Queue(controller.root, controller.node.path(controller.cfg["followup"]))
    require(q.authority["id"] == controller.owner["authority"], "unbound lead authority")
    frozen = stack.enter_context(probe.open_baseline(controller.baseline / "baseline.json"))
    require(q.authority["id"] == frozen.authority and q.kind == frozen.kind, "different follow-up B")
    return q, frozen


def writer_supports_pages(path, authority, now):
    """A live writer must understand the shorter evidence chain before activation."""
    try:
        if path.is_symlink() or not path.is_file():
            return False
        state = decode(path.read_bytes())
        return (state.get("cdx_page_v1") is True and state.get("cdx_authority") == authority
                and state.get("state") in ("idle", "consumed") and 0 <= now-state["at"] < 90)
    except (OSError, ValueError, KeyError, TypeError):
        return False


class Service:
    def __init__(self, controller, stack, *, opener=None):
        self.queue, self.frozen = prepare(controller, stack)
        self.permission = controller.status.parent / "annual-window.json"
        self.queue.printed_home = controller.status.parent / "edition-flow"
        self.validate()
        annual_fair.prepare_retries(self.queue.path)
        cfg = decode((controller.fcfg.parent / "discovery.json").read_bytes())
        self.writer_status = controller.status / "writer.json"
        self.window = annual_http.Window(controller.node.path(controller.cfg["annual"]), self.queue.authority["id"],
                                         self.queue.kind, cfg["agent"], header_ready=self._writer,
                                         **({"opener": opener} if opener else {}))
        self.reserve = controller.inbox.reserve
        self.pending = {}
        # Parse the provider's maximum JSON body including Python string,
        # list and dict expansion, while keeping headroom for the baseline.
        self.work_bytes = 16*cdx.MAX_RESPONSE + annual_http.MAX_BYTES
        self.width = max(1, ((resources.available(available_memory()) or 0)-64*MIB)//self.work_bytes)
        self.pool = stack.enter_context(ThreadPoolExecutor(self.width, thread_name_prefix="d140-year"))
        self.next_report, self.status = 0, {}

    def _writer(self):
        return writer_supports_pages(self.writer_status, self.queue.authority["id"], self.window.clock())

    def validate(self):
        authorization = decode(self.permission.read_bytes())
        require(authorization == dict(schema="d140.new-leads.v1", authority=self.queue.authority["id"],
                                     kind=self.queue.kind, endpoint=cdx.ENDPOINT, query_scope=cdx.QUERY_SCOPE,
                                     source="d140.processed", priority="explicit_web_first"),
                "annual window is not bound to the approved scope")

    def tick(self, *, once=False):
        self.validate()
        done = [f for f in self.pending if f.done()]
        for task in done:
            task.result()
            del self.pending[task]
        service = self.window.ready()
        now = self.window.clock()
        until = max(service["next_epoch"], service["busy_until"])
        active = set(self.pending.values())
        available = resources.available(available_memory()) or 0
        disk = shutil.disk_usage(self.window.path).free - self.reserve
        room = min(self.width-len(active), max(0, (available-64*MIB)//self.work_bytes),
                   max(0, disk//annual_http.MAX_BYTES-len(active)),
                   max(0, service["width"]-len(active)), service["free"])
        started = 0
        if room and until <= now:
            with database(self.queue.path) as db:
                offers = annual_fair.ready(self.queue, db, 1 if once else room, active=active)
            for row in offers:
                if self.frozen.index.contains(row["year"], row["hostname"]):
                    raise ValueError("annual target present in B")
                self.frozen.index.verify_sources()
                locator = self.queue.current(row)
                if once:
                    run_one(self.queue, self.window, row, locator)
                    started = 1
                    break
                future = self.pool.submit(run_one, self.queue, self.window, row, locator)
                self.pending[future] = row["id"]
                started += 1
                if started >= room:
                    break
        if once or now >= self.next_report:
            covered = annual_fair.reconcile_ledger(self.queue.root, self.queue.path,
                                                   authority=self.queue.authority["id"])
            self.status = self.queue.summary()
            self.status["reconciled"] = covered
            with database(self.window.path) as db:
                self.status.update(dict(db.execute("""SELECT count(*) AS pages,
                    coalesce(sum(requests),0) AS requests,coalesce(sum(length(body)),0) AS bytes
                    FROM annual_attempt""").fetchone()))
                self.status["recent"] = annual_signals.sample(db, now)
                self.status["page_counts"] = dict(annual_http.page_status(db), writer=self._writer())
                self.status["unfinished"] = db.execute("SELECT count(*) FROM attempts WHERE reported IS NULL").fetchone()[0]
                last = db.execute("SELECT meta FROM annual_attempt WHERE meta IS NOT NULL ORDER BY id DESC LIMIT 1").fetchone()
                if last:
                    self.status["last"] = decode(last["meta"])
            self.next_report = now+10
        if self.pending:
            wait(self.pending, timeout=.5, return_when=FIRST_COMPLETED)
        state = ("checking" if self.pending or started else "cooldown" if until > now else
                 "disk_pressure" if disk < annual_http.MAX_BYTES else "memory_pressure" if not room else "idle")
        return dict(self.status, state=state, active=len(self.pending), width=service["width"],
                    next_epoch=service["next_epoch"], pressure=service["pressure"], submitted=started)
