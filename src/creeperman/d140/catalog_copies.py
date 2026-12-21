"""Reacquire a public PANDORA catalogue copy through the two existing service clocks.

This does not issue an annual CDX query or interpret a custody timestamp as
the observation date. The manifest retains the previous catalogue identity,
request cost and byte proof. There is no arbitrary URL endpoint.
"""
from __future__ import annotations

import hashlib
import io
import json
import re
import sqlite3
import time
from datetime import datetime
from urllib.parse import urlencode, urlsplit

from . import gate
from .rpc_writer import Writer
from .acquire import Acquisition, Stop
from .common import MIB, database, decode, fingerprint, require, uid, wire

HOSTS = {"pandora.nla.gov.au", "www.pandora.nla.gov.au"}
VER = "d140.pandora.catalog-copies.v1"
DDL = """
CREATE TABLE IF NOT EXISTS catalogue_copy_attempt(
 id TEXT PRIMARY KEY, scope TEXT NOT NULL, url TEXT NOT NULL, provider TEXT NOT NULL,
 issued REAL NOT NULL, expires REAL NOT NULL, requests_max INTEGER, bytes_max INTEGER,
 window INTEGER, grant BLOB NOT NULL, cost BLOB, reported REAL, response BLOB);
CREATE INDEX IF NOT EXISTS catalogue_history ON catalogue_copy_attempt(scope,issued DESC);
"""


def catalogue(tep):
    require(isinstance(tep, str) and re.fullmatch(r"/tep/[1-9]\d{0,9}", tep, re.ASCII), "invalid PANDORA title")
    return "http://pandora.nla.gov.au" + tep


def availability(tep):
    return "https://archive.org/wayback/available?" + urlencode({"url": catalogue(tep), "timestamp": "20100101"})


def preserved(tep, response):
    """An availability result is a recovery locator only."""
    name = catalogue(tep)
    value = json.loads(response)
    require(value["url"].rstrip("/") == name, "different PANDORA availability query")
    nearest = value.get("archived_snapshots", {}).get("closest")
    if not nearest or nearest.get("available") is not True or str(nearest.get("status")) != "200":
        return None
    address = nearest["url"]
    match = re.fullmatch(r"https?://web\.archive\.org/web/(\d{14})/(https?://.+)", address, re.ASCII)
    require(match and nearest["timestamp"] == match[1], "different catalogue replay")
    stamp, original = match.groups()
    datetime.strptime(stamp, "%Y%m%d%H%M%S")
    host = urlsplit(original)
    require(host.hostname in HOSTS and host.path in {tep, tep + "/"} and host.username is None
            and host.netloc in (host.hostname, host.hostname + ":80", host.hostname + ":443")
            and not host.query and not host.fragment and host.geturl() == original, "different PANDORA title")
    return f"https://web.archive.org/web/{stamp}id_/{original}"


class Copies:
    """Share existing provider reservations. Replay and CDX are different operations."""
    def __init__(self, frontier, window, agent, *, clock=time.time, transfer=Acquisition):
        self.frontier, self.window, self.agent = frontier, window, agent
        self.clock, self.transfer = clock, transfer
        self._writer = {}
        for owner in (frontier, window):
            self._writer[owner.path] = Writer(owner.path)
            with database(owner.path, schema=DDL):
                pass

    def _transaction(self, owner, op):
        writer = self._writer[owner.path]
        started = time.perf_counter()
        # Retry only SQLITE_BUSY at transaction entry. HTTP is never inside op.
        while True:
            try:
                return writer.run("catalogue", op, lambda db, exc: None, started)
            except sqlite3.OperationalError as exc:
                if getattr(exc, "sqlite_errorcode", None) != sqlite3.SQLITE_BUSY:
                    raise
                if time.perf_counter() - started >= owner.lease_seconds:
                    raise

    def acquire(self, tep, *, receipt=None, original=None):
        if receipt is None:
            require(original is None, "unexpected catalogue body")
            url, owner, provider = availability(tep), self.frontier, "ia"
        else:
            require(receipt["url"] == availability(tep) and receipt["code"] == 200
                    and hashlib.sha256(original).hexdigest() == receipt["sha256"], "unbound catalogue lookup")
            url = preserved(tep, original)
            if not url:
                return {"state": "no_available_copy", "tep": tep}, None
            owner, provider = self.window, "web.archive.org"
        return self._request(tep, url, owner, provider)

    def issue_metadata(self, task_id):
        """Inspect a previously blocked issue without re-queuing the original or reading OCR."""
        with database(self.frontier.path) as db:
            row = db.execute("""SELECT description FROM tasks WHERE task_id=? AND state='BLOCKED'
                             AND reason='invalid_or_restricted_edition'""", (task_id,)).fetchone()
        require(row is not None, "no blocked issue")
        task = decode(row[0])
        item = task["edition"]["id"]
        require(task["format"] == "periodical" and task["provider"] == "ia"
                and task["transport"] == "https" and task["task_id"] == task_id
                and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", item)
                and task["source_url"] == "https://archive.org/metadata/" + item, "invalid issue binding")
        return self._request("metadata:" + item, task["source_url"], self.frontier, "ia")

    def _request(self, tep, url, owner, provider):
        require(urlsplit(url).hostname in owner.providers[provider]["hosts"], "unapproved archive host")
        scope = fingerprint([VER, tep, url])
        attempt = uid()
        request = dict(provider=provider, reuse=None, requests_max=7, bytes_max=8 * MIB)

        def reserve(db):
            now = self.clock()
            row = db.execute("SELECT * FROM catalogue_copy_attempt WHERE scope=? ORDER BY issued DESC LIMIT 1",
                             (scope,)).fetchone()
            if row:
                if row["response"]:
                    existing = decode(row["response"])
                    if existing["code"] == 200 or existing["code"] in (401, 403, 404, 410):
                        return dict(existing, state="prior"), None
                if row["reported"] is None and row["expires"] > now:
                    return dict(state="wait", until=row["expires"], tep=tep), None
            budget = owner._reserve(db, request, now, attempt, node="seeder")
            if not budget:
                until = db.execute("SELECT max(next_epoch,busy_until) FROM providers WHERE provider=?",
                                   (provider,)).fetchone()[0]
                return dict(state="wait", until=until, tep=tep), None
            window, grant = budget
            grant.update(source_url=url, network_timing=True)
            db.execute("INSERT INTO catalogue_copy_attempt VALUES(?,?,?,?,?,?,?,?,?,?,NULL,NULL,NULL)",
                       (attempt, scope, url, provider, now, grant["expires_at"], request["requests_max"],
                        request["bytes_max"], window, wire(grant)))
            return window, grant

        window, grant = self._transaction(owner, reserve)
        if grant is None:
            return window, None
        cost = dict(requests=0, bytes=0, unknown=False)

        def persist(value):
            def update(db):
                require(db.execute("UPDATE catalogue_copy_attempt SET cost=? WHERE id=? AND reported IS NULL",
                                   (wire(value), attempt)).rowcount == 1, "lost catalogue reservation")

            self._transaction(owner, update)

        tx = self.transfer({"grant": grant}, cost, persist, agent=self.agent, timeout=25)
        buffer = io.BytesIO()
        data, started = None, time.monotonic()
        try:
            tx.authorize(url)
            status, headers = tx.get(url, buffer, 4 * MIB, exact=False, passthrough=True)
            if status == 200 and "x-archive-wayback-runtime-error" not in headers:
                data = buffer.getvalue()
            reason = "received" if data else "http_error"
        except Stop as exc:
            status, reason = cost.get("last_status", 0), exc.reason
            if reason.startswith("robots"):
                status = 0
        cost["elapsed_ms"] = round((time.monotonic() - started) * 1000)
        result = dict(scope=scope, url=url, tep=tep, code=status if data else (status if status != 200 else 0),
                      state=reason, id=attempt, sha256=hashlib.sha256(data).hexdigest() if data else None,
                      bytes=len(data) if data else 0, at=self.clock(), cost=cost)

        def reconcile(db):
            require(db.execute("""UPDATE catalogue_copy_attempt SET cost=?,reported=?,response=?
                WHERE id=? AND reported IS NULL""", (wire(cost), result["at"], wire(result), attempt)).rowcount == 1,
                    "different catalogue grant")
            gate.reconcile(db, dict(window=window, attempt_id=attempt, **request),
                           cost, result["at"], provider, reason=reason)

        self._transaction(owner, reconcile)
        return result, data
