"""Exact CDX requests for newly reviewed D140 leads only.

A single process owns this ledger. Each physical attempt is reserved before I/O,
including robots and failed reads. Only complete, exact-scope raw responses are
reusable. The HTTP workers never open the authoritative ledger for writing.
"""
from __future__ import annotations

import hashlib
import io
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from .. import annual, cdx
from ..source_network import ROBOTS_BYTES
from . import annual_signals, gate, http_memory, pacing, parallel
from .acquire import Stop, open_source
from .common import bind, database, decode, digest, fingerprint, mkdir, require, uid, wire
from .frontier import ProviderBudget


PROVIDER = "web.archive.org"
MAX_CALLS = 7  # robots, up to five same-host redirects, and exactly one CDX page
MAX_BYTES = (MAX_CALLS - 1) * (ROBOTS_BYTES + 1) + cdx.MAX_RESPONSE + 1
POLICY = dict(hosts=[PROVIDER], window_seconds=3600, requests=None, bytes=None,
              interval_s=0, adaptive={"initial_s": 1})
DDL = """
CREATE TABLE IF NOT EXISTS providers(
 provider TEXT PRIMARY KEY, policy BLOB, window INTEGER, requests INTEGER, bytes INTEGER,
 active TEXT, busy_until REAL, next_epoch REAL, interval REAL);
CREATE TABLE IF NOT EXISTS annual_attempt(
 id INTEGER PRIMARY KEY, frame TEXT NOT NULL, url TEXT NOT NULL, started TEXT NOT NULL,
 requests INTEGER, meta TEXT, body BLOB, sha256 TEXT);
CREATE INDEX IF NOT EXISTS annual_lookup ON annual_attempt(frame,url,id);
CREATE TABLE IF NOT EXISTS attempts(
 attempt_id TEXT PRIMARY KEY, ref INTEGER UNIQUE NOT NULL REFERENCES annual_attempt,
 provider TEXT NOT NULL, hostname TEXT NOT NULL, year INTEGER NOT NULL,
 requests_max INTEGER NOT NULL,bytes_max INTEGER NOT NULL,window INTEGER,
 issued REAL NOT NULL,expires REAL NOT NULL,reported REAL,cost BLOB,origin BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS annual_page_sample(
 response INTEGER PRIMARY KEY REFERENCES annual_attempt,
 scalar INTEGER REFERENCES annual_attempt,state TEXT NOT NULL,observed INTEGER,expected INTEGER);
CREATE INDEX IF NOT EXISTS annual_calibration ON annual_page_sample(response) WHERE state!='header';
CREATE INDEX IF NOT EXISTS annual_origin ON attempts(hostname,year);
CREATE INDEX IF NOT EXISTS open_year ON attempts(expires) WHERE reported IS NULL;
""" + pacing.DDL + annual_signals.DDL


class Wait(annual.Unfinished):
    def __init__(self, reason, due):
        self.due = due
        super().__init__(reason)


PAGE_MODE = "cdx-response-pages-v1"


class NoTotal(Exception):
    """A page lacking a total can still be reused in the counted traversal."""


def _page_stamp(ref, url, sha256, pages):
    return fingerprint([PAGE_MODE, ref, url, sha256, pages])


def _header(db, ref):
    row = db.execute("SELECT url,sha256,meta FROM annual_attempt WHERE id=?", (ref,)).fetchone()
    meta = decode(row["meta"])
    if "cdx_pages" not in meta:
        return None
    pages = meta["cdx_pages"]
    require(type(pages) is int and pages >= 0 and meta.get("cdx_pages_sha256") ==
            _page_stamp(ref, row["url"], row["sha256"], pages), "changed CDX page count")
    return pages


def _header_year(requests, result, header):
    """Full numbered traversal. Never infer completion from an empty page or missing resume key."""
    hostname, year = result["hostname"], result["year"]
    ids = result["request_ids"]
    params = cdx.annual_params(hostname, year)
    result["pagination"] = PAGE_MODE
    number, pages = 0, None
    while pages is None or number < pages:
        rows, witness = requests.get({**params, "page": number}, lambda b: annual.read_page(b, hostname, year), ids)
        indicated = header(ids[-1])
        if indicated is None:
            raise NoTotal
        if (pages is not None and pages != indicated) or (not indicated and rows):
            raise annual.Unfinished("invalid_response: inconsistent CDX page count")
        pages = result["reported_pages"] = indicated
        result["rows_seen"] += rows
        result["completed_pages"] += 1
        if witness and ("first_witness" not in result
                        or annual._witness_preference(witness) < annual._witness_preference(result["first_witness"])):
            result["first_witness"] = {**witness, "request_id": ids[-1]}
        number += 1
    if not pages:
        # Even a header reporting zero needs the original independent check.
        unpaged = {k: v for k, v in params.items() if k != "pageSize"}
        requests.get(unpaged, lambda b: annual.read_page(b, hostname, year, expect_empty=True), ids)
        result["completed_pages"] += 1
    result["query_scope_complete"] = True
    result["state"] = "potential_witness" if result["rows_seen"] else "completed_no_filtered_match"


def _calibrated(db):
    # Learn only from two distinct host-years with independently paid scalar
    # AND page-zero responses. Even one newer missing/conflicting header disarms it.
    rows = db.execute("""SELECT s.state,a.hostname,a.year FROM annual_page_sample s
             JOIN attempts a ON a.ref=s.response WHERE s.state!='header'
             ORDER BY s.response DESC LIMIT 2""").fetchall()
    return len({(r[1], r[2]) for r in rows if r[0] == "matched"}) == 2


def page_status(db):
    counts = dict(db.execute("SELECT state,count(*) FROM annual_page_sample GROUP BY state"))
    return dict(matched=counts.get("matched", 0), missing=counts.get("missing", 0),
                conflict=counts.get("conflict", 0), header_queries=counts.get("header", 0),
                calibrated=_calibrated(db))


def fresh(hostname, year):
    return dict(hostname=hostname, year=year, query_scope=cdx.QUERY_SCOPE, request_ids=[],
                rows_seen=0, completed_pages=0, query_scope_complete=False)


def checked(row, parser):
    raw = row["body"]
    if raw is not None:
        require(hashlib.sha256(raw).hexdigest() == digest(row["sha256"]), "different retained CDX bytes")
    return annual.Requests.decode(decode(row["meta"]), raw, parser)


def replay(db, result):
    """Recalculate the complete frame including an explicit empty check on a scalar zero."""
    ids = iter(result["request_ids"])

    class Reader:
        def get(self, params, parser, collected):
            identity = next(ids, None)
            require(type(identity) is int, "missing annual receipt")
            row = db.execute("SELECT * FROM annual_attempt WHERE id=?", (identity,)).fetchone()
            require(row and row["frame"] == cdx.QUERY_SCOPE and row["url"] in annual.request_urls(params)
                    and row["meta"] is not None, "wrong annual receipt")
            collected.append(identity)
            return checked(row, parser)

    current = fresh(result["hostname"], result["year"])
    if result.get("pagination") == PAGE_MODE:
        try:
            _header_year(Reader(), current, lambda ref: _header(db, ref))
        except NoTotal:
            raise ValueError("missing CDX page count") from None
    else:
        annual.collect_year(Reader(), current, current)
    require(current == result, "different annual query replay")
    return current


class Window(ProviderBudget):
    """Reuse the production grant accounting with an independent, URL-bound CDX service clock."""
    require_history = False
    providers = {PROVIDER: POLICY}
    publisher = dict(parallel=[PROVIDER])

    def __init__(self, path, authority, kind, agent, *, timeout=30, clock=time.time, opener=open_source,
                 header_ready=lambda: False):
        self.header_ready = header_ready
        self.path, self.agent, self.clock = Path(path), agent, clock
        self.opener, self.timeout = opener, timeout
        require(isinstance(agent, str) and agent.strip() and agent.isprintable(), "missing CDX user agent")
        require(opener is not open_source or kind == "recorded", "no network for synthetic annual targets")
        self.lease_seconds = timeout * MAX_CALLS + 30
        self.thread = threading.local()
        mkdir(self.path.parent)
        with database(self.path, write=True, schema=DDL) as db:
            bind(db, "annual-network-v1", [kind, authority, cdx.ENDPOINT, cdx.QUERY_SCOPE, POLICY])
            db.execute("INSERT OR IGNORE INTO providers VALUES(?,?,-1,0,0,NULL,0,0,0)", (PROVIDER, wire(POLICY)))
            require(db.execute("SELECT policy FROM providers WHERE provider=?", (PROVIDER,)).fetchone()[0]
                    == wire(POLICY), "different annual budget")
            pacing.configure(db, PROVIDER, POLICY)
            parallel.enable(db, [PROVIDER])

    def ready(self):
        with database(self.path) as db:
            r = db.execute("""SELECT width,peak,pressure,p.next_epoch,p.busy_until,f.delay,f.duration,
                f.robots,f.header_rate,(SELECT count(*) FROM origin_grants WHERE deadline>?) AS live
                FROM providers p JOIN origin_windows w USING(provider)
                JOIN provider_feedback f USING(provider) WHERE provider=?""", (self.clock(), PROVIDER)).fetchone()
            width = 1 if r["robots"] or r["header_rate"] else r["width"]
            return {**dict(r), "width": width, "free": max(0, width-r["live"])}

    def _open(self, row, locator, params, parser, ids):
        urls = annual.request_urls(params)
        url = urls[0]
        now = self.clock()
        with database(self.path, write=True) as db:
            placeholders = ",".join("?" for _ in urls)
            prior = db.execute(f"""SELECT a.*,p.expires FROM annual_attempt a LEFT JOIN attempts p ON p.ref=a.id
                WHERE a.frame=? AND a.url IN ({placeholders}) ORDER BY a.id DESC LIMIT 1""",
                (cdx.QUERY_SCOPE, *urls)).fetchone()
            if prior:
                if prior["meta"] is None:
                    if prior["expires"] is None or prior["expires"] > now:
                        raise Wait("unresolved_reservation", prior["expires"] or now+self.lease_seconds)
                elif decode(prior["meta"])["state"] == "received":
                    ids.append(prior["id"])
                    return checked(prior, parser), None
            key = uid()
            request = dict(provider=PROVIDER, requests_max=MAX_CALLS, bytes_max=MAX_BYTES, reuse=None)
            budget = self._reserve(db, request, now, key)
            if not budget:
                state = db.execute("SELECT next_epoch FROM providers WHERE provider=?", (PROVIDER,)).fetchone()
                raise Wait("service_wait", max(now, state[0]))
            window, grant = budget
            grant["source_url"] = url
            started = datetime.fromtimestamp(now, timezone.utc).isoformat()
            identity = db.execute("INSERT INTO annual_attempt(frame,url,started) VALUES(?,?,?)",
                                  (cdx.QUERY_SCOPE, url, started)).lastrowid
            db.execute("INSERT INTO attempts VALUES(?,?,?,?,?,?,?,?,?,?,NULL,NULL,?)",
                       (key, identity, PROVIDER, row["hostname"], row["year"], MAX_CALLS, MAX_BYTES,
                        window, now, grant["expires_at"], wire(locator)))
        ids.append(identity)
        return None, (identity, grant)

    def _save(self, key, cost):
        with database(self.path, write=True) as db:
            require(db.execute("UPDATE attempts SET cost=? WHERE attempt_id=? AND reported IS NULL",
                               (wire(cost), key)).rowcount, "lost CDX reservation")

    def fetch(self, request, parser):
        identity, grant = request
        key, url = grant["attempt_id"], grant["source_url"]
        cost = dict(requests=0, bytes=0, unknown=False)
        transfer = annual_signals.Metered({"grant": grant}, cost, lambda c: self._save(key, c),
                               agent=self.agent, timeout=self.timeout, opener=self.opener, clock=self.clock)
        if not hasattr(self.thread, "memo"):
            self.thread.memo = http_memory.Memory()
        transfer.memo = self.thread.memo
        sink = io.BytesIO()
        begin = time.monotonic()
        try:
            transfer.authorize(url)
            code, headers = transfer.get(url, sink, cdx.MAX_RESPONSE, exact=False, passthrough=True)
            data = sink.getvalue() if code == 200 else None
            meta = dict(state="received" if code == 200 else "http_error", http_status=code, truncated=False)
            if code == 200:
                # Retain only the integer value and bind it to this exact
                # request and response. Never retain arbitrary HTTP headers.
                total = headers.get("x-cdx-num-pages", "")
                if total.isascii() and total.isdecimal() and len(total) <= 10:
                    meta["cdx_pages"] = int(total)
                    meta["cdx_pages_sha256"] = _page_stamp(
                        identity, url, hashlib.sha256(data).hexdigest(), int(total))
                if "x-archive-wayback-runtime-error" in headers:
                    meta["state"] = "cdx_runtime_error"
        except Stop as exc:
            data = None
            meta = dict(state=exc.reason, http_status=cost.get("last_status"), truncated="oversized" in exc.reason)
        cost["elapsed_ms"] = round((time.monotonic()-begin)*1000)
        now = self.clock()
        with database(self.path, write=True) as db:
            row = db.execute("SELECT * FROM attempts WHERE attempt_id=? AND reported IS NULL", (key,)).fetchone()
            require(row and row["ref"] == identity, "unbound CDX reservation")
            wave = annual_signals.Wave(db, row, now)
            gate.reconcile(db, row, cost, now, PROVIDER, reason=meta["state"], wave=wave)
            meta["hops"] = transfer.hops
            meta["pressure"] = dict(wave.signals, robots_s=cost["pace"].get("robots", 0),
                                    applied_s=cost.get("retry_after_s", 0),
                                    next_epoch=db.execute("SELECT next_epoch FROM providers WHERE provider=?",
                                                          (PROVIDER,)).fetchone()[0])
            db.execute("UPDATE attempts SET reported=?,cost=? WHERE attempt_id=?", (now, wire(cost), key))
            db.execute("""UPDATE annual_attempt SET requests=?,meta=?,body=?,sha256=? WHERE id=?""",
                       (cost["requests"], wire(meta).decode(), data,
                        hashlib.sha256(data).hexdigest() if data is not None else None, identity))
        transfer.memo.commit(dict(attempt_id=key, cost=cost, outcome="complete"), dict(late=now>=grant["expires_at"]))
        return annual.Requests.decode(meta, data, parser)

    def _page_mode(self, row):
        # A previously issued target keeps its original traversal across
        # restarts, including old failures and ambiguous reservations.
        if not self.header_ready():
            return False
        with database(self.path) as db:
            if not _calibrated(db):
                return False
            params = cdx.annual_params(row["hostname"], row["year"])
            count = {k: v for k, v in params.items() if k not in ("fl", "output")}
            urls = annual.request_urls({**count, "showNumPages": "true"})
            marks = ",".join("?" for _ in urls)
            return not db.execute(f"""SELECT 1 FROM annual_attempt WHERE frame=?
                  AND url IN ({marks}) LIMIT 1""", (cdx.QUERY_SCOPE, *urls)).fetchone()

    def _observe(self, result, mode):
        ids = result["request_ids"]
        scalar = ids[0] if mode == "counted" else None
        if scalar and not result["reported_pages"]:
            return  # The scalar-zero confirmation is unpaged.
        pages = ids[1:] if scalar else ids
        n = result.get("reported_pages")
        if mode == "header" and not n:
            pages = pages[:1]  # the second check was deliberately unpaged
        with database(self.path, write=True) as db:
            totals = [_header(db, ref) for ref in pages]
            conflict = any(k is not None and k != n for k in totals) or mode == "conflict"
            state = ("conflict" if conflict else "missing" if mode == "missing" or None in totals
                     else "matched" if scalar else "header")
            db.execute("""INSERT OR IGNORE INTO annual_page_sample VALUES(?,?,?,?,?)""",
                       (pages[0], scalar, state, totals[0], n))
        if conflict:
            raise annual.Unfinished("invalid_response: inconsistent CDX page count")

    def query(self, row, locator, before):
        window = self

        class Requests:
            def get(self, params, parser, ids):
                before()
                hit, request = window._open(row, locator, params, parser, ids)
                return hit if request is None else window.fetch(request, parser)

        result = fresh(row["hostname"], row["year"])
        if self._page_mode(row):
            def total(ref):
                with database(self.path) as db:
                    return _header(db, ref)
            try:
                _header_year(Requests(), result, total)
            except NoTotal:
                self._observe(result, "missing")
                result = fresh(row["hostname"], row["year"])
            except annual.Unfinished as exc:
                if str(exc) == "invalid_response: inconsistent CDX page count":
                    self._observe(result, "conflict")
                raise
            else:
                # The writer may have changed while a slow page was in flight.
                if self.header_ready():
                    self._observe(result, "header")
                    return result
                result = fresh(row["hostname"], row["year"])
        annual.collect_year(Requests(), row, result)
        self._observe(result, "counted")
        return result
