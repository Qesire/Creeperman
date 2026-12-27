"""Independent, witnessed directory indexes feeding native D140 downloads.

Each service has one immutable index receipt in this campaign. The index
only selects a potential original; it cannot confer a website year.
"""
from __future__ import annotations

import base64
from datetime import date
import hashlib
from html.parser import HTMLParser
import io
import re
import sqlite3
import time
from urllib.parse import urljoin, urlsplit, urlunsplit

from .. import source_semantics
from ..locking import CollectorBusy, collector_lock
from .acquire import Acquisition, Stop, open_source
from .common import MIB, database, decode, fingerprint, integer, require, save
from .discover import Owner, _empty
from .lsm_directory import ARCHIVE

INDEXES = {
    "lsm": ARCHIVE,
    "impress": "https://internet.watch.impress.co.jp/www/backno/kikaku.htm",
    "education": "https://www.educationworld.com/awards/past/months/arc_r0599.shtml",
}


class Index(Owner):
    """Reserve robots + listing together. Publish after a non-late confirmation."""

    def __init__(self, hub, root, key, provider, *, opener=open_source, agent="Creeperman-D140"):
        url = INDEXES[key]
        cfg = hub.discovery
        require(hub.kind == "recorded" and cfg and provider in cfg["providers"]
                and urlsplit(url).hostname in hub.providers[provider]["hosts"],
                "unregistered directory provider")
        self.key, self.url, self.provider = key, url, provider
        self.kind = hub.kind
        self.formats = ["text" if key == "lsm" else "html"]
        self.routes = {provider: dict(provider=provider, output_max_bytes=8*MIB, bytes_max=4*MIB)}
        super().__init__(root/key, hub, self, node=cfg["node"], kind=hub.kind, lane="pages",
                         limits=hub.limits, opener=opener, clock=hub.clock, agent=agent)
        self.snapshot = self.state/"index.json"
        self.review = self.state/"review.json"

    def _verified(self, item):
        require(all(isinstance(item.get(k), str) for k in ("content", "attempt_id", "url")),
                "incomplete directory index")
        body = base64.b64decode(item["content"], validate=True)
        with database(self.control.path) as db:
            row = db.execute("""SELECT a.provider,a.url_sha256,r.sha256,r.bytes
                FROM discovery_attempts a JOIN discovery_responses r USING(attempt_id)
                WHERE a.attempt_id=? AND a.node_id=? AND a.lane='pages' AND a.reported<a.expires
                AND a.reason='directory_index_received'""", (item["attempt_id"], self.node)).fetchone()
        require(item["url"] == self.url and row and tuple(row) ==
                (self.provider, fingerprint(self.url), hashlib.sha256(body).hexdigest(), len(body)),
                "unverified directory index")
        return body

    def _publish(self, item):
        if "blocked" in item:
            save(self.review, item)
            return
        self._verified(item)
        save(self.snapshot, item)

    def read(self, *, acquire=False):
        with collector_lock(self.state/"turn"):
            self.recover(publish=self._publish)
            if self.review.exists():
                reason = decode(self.review.read_bytes()).get("blocked")
                require(isinstance(reason, str), "incomplete directory review")
                raise ValueError("blocked directory index " + reason)
            if self.snapshot.exists():
                return self._verified(decode(self.snapshot.read_bytes()))
            if not acquire:
                return None
            request = self._request(self.url)
            request["discovery"]["directory_index"] = self.key
            save(self.journal, {"phase": "CLAIM", "request": request})
            grant = self._claim(request)
            if not grant:
                return None
            cost, started = _empty(), time.monotonic()

            def debit(value):
                self._record(grant, value, "interrupted", phase="RUN")

            debit(cost)
            out = io.BytesIO()
            tx = Acquisition(dict(grant=grant, data_kind=self.kind), cost, debit, agent=self.agent,
                             clock=self.clock, timeout=self.limits.timeout, opener=self.opener)
            body = publication = None
            try:
                tx.read(self.url, out, MIB, redirects=False)
                body = out.getvalue()
                if not body:
                    body = None
                    raise Stop("empty_directory_index", "blocked")
                publication = dict(url=self.url, attempt_id=grant["attempt_id"],
                                   content=base64.b64encode(body).decode("ascii"))
                reason = "directory_index_received"
            except Stop as exc:
                reason = self.wait_reason = exc.reason
                if exc.outcome == "blocked":
                    publication = dict(url=self.url, attempt_id=grant["attempt_id"], blocked=reason)
                self.wait = max(30, cost.get("retry_after_s", 0))
            cost["elapsed_ms"] = round((time.monotonic()-started)*1000)
            self._record(grant, cost, reason, phase="REPORT", response=body, publication=publication)
            self.recover(publish=self._publish)
            if self.review.exists():
                raise ValueError("blocked directory index " + reason)
            return body


class _Links(HTMLParser):
    def __init__(self):
        super().__init__()
        self.items = []
        self.section = self.link = None
        self.previous = ""

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            fields = dict(attrs)
            section = fields.get("name") or ""
            if re.fullmatch(r"\d{4}", section):
                self.section = int(section)
            self.link = None
            if fields.get("href") and sum(k == "href" for k, _ in attrs) == 1:
                self.link = [self.getpos(), self.section, self.previous, fields["href"], ""]

    def handle_endtag(self, tag):
        if tag == "a" and self.link:
            self.items.append(self.link)
            self.link = None

    def handle_data(self, text):
        if self.link:
            self.link[-1] += text
        if text.strip():
            self.previous = text.strip()


def candidates(key, body):
    """Search observed links, binding article and edition dates to their indexes."""
    base = INDEXES[key]
    parser = _Links()
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        text = body.decode("cp932" if key == "impress" else "latin1")
    parser.feed(text)
    parser.close()
    if key == "education":
        require(re.search(r"<title>May, 1999 \| Education World</title>", text, re.I),
                "wrong review issue")
    index_hash = hashlib.sha256(body).hexdigest()
    found = {}
    for pos, section, before, href, label in parser.items:
        if not label.strip() or re.search(r"[\x00-\x20\\#?]", href):
            continue
        try:
            parsed = urlsplit(urljoin(base, href))
        except ValueError:
            continue
        if parsed.netloc != urlsplit(base).netloc or parsed.scheme not in ("http", "https"):
            continue
        # The historical Watch index publishes HTTP links. Retain the exact
        # href alongside the same-host HTTPS retrieval path.
        url = urlunsplit(parsed._replace(scheme="https"))
        if url in found:
            continue
        rank = 1
        if key == "lsm":
            m = re.fullmatch(r"LSM\.(\d{4}-\d\d-\d\d)\.gz", href)
            if not m or label.strip() != href:
                continue
            try:
                year = date.fromisoformat(m[1]).year
            except ValueError:
                continue
            rank = 3
        elif key == "education":
            if not re.fullmatch(r"/awards/past/r0599-\d\d\.shtml", parsed.path):
                continue
            year = 1999
        else:
            m = re.fullmatch(r"/www/article/(?:(\d{4})/|(9[6-9]))(\d\d)(\d\d)/[a-zA-Z0-9_-]+\.html?",
                             parsed.path)
            if not m:
                continue
            year = int(m[1] or "19"+m[2])
            try:
                day = date(year, int(m[3]), int(m[4]))
            except ValueError:
                continue
            if section != year or not before.endswith(f"【{day.month}月{day.day}日】"):
                continue
            # Prefer curated lists over general features.
            if re.search("プロバイダー|名産品|就職|公式サイト|ISP", label, re.I):
                rank = 3
            elif re.search("リンク集|サイト集|サイト一覧", label):
                rank = 2
            else:
                continue
        if 1996 <= year <= 2001:
            found[url] = dict(url=url, rank=rank, year=year, index_sha256=index_hash,
                              index=base, href=href, position=list(pos), title=label.strip())
    return sorted(found.values(), key=lambda item: -item["rank"])


def prepare(hub, key, provider, item, history=None):
    url = item["url"]
    semantics = source_semantics.describe(dict(
        kind="file_descriptor", identity=url, url=url, metadata_locator=INDEXES[key]+"#"+fingerprint(item),
        temporalCoverage=[str(item["year"])]))
    source = dict(source_id=key+"-"+fingerprint(url)[:24], source_url=url,
                  origin_family=key, source_role="original", source_semantics=semantics,
                  format="text" if key == "lsm" else "html")
    if key == "lsm":
        source["charset"] = "iso-8859-1"
    return hub.prepare(source, provider=provider, transport="https", contract="directory-"+key+"-v1",
                       priority=item["rank"], requests_max=3 if key == "education" else 2,
                       bytes_max=4*MIB, input_max_bytes=3*MIB,
                       output_max_bytes=8*MIB, history_db=history)


class Feed:
    """One lookahead buffer per provider, continuously consumed by the normal claim path."""

    def __init__(self, hub, root, *, providers, max_pending=3, history=None, acquire=False,
                 agent="Creeperman-D140", opener=open_source, exclude=()):
        require(hub.publisher and providers and set(providers) <= INDEXES.keys()
                and len(set(providers.values())) == len(providers), "expected independent directory services")
        self.indexes = {k: Index(hub, root, k, p, opener=opener, agent=agent) for k, p in providers.items()}
        self.limit = integer(max_pending, 1, hub.discovery["max_pending"])
        self.history, self.acquire = history, acquire
        self.exclude = set(exclude)
        self.pending, self.next_check, self.futures = {}, {}, {}
        self.problems = {}

    def _fill(self, index, pending):
        from . import gate

        hub, provider = index.control, index.provider
        with database(hub.path) as db:
            db.execute("BEGIN")
            request = dict(index._request()["discovery"], provider=provider)
            demand, _ = gate._demand(hub, db, hub.clock(), request, observe_pages=True)
            if not demand:
                return 0
            depth = db.execute("""SELECT count(*) FROM (
                SELECT task_id FROM tasks WHERE provider=? AND state IN ('READY','LEASED','DEFERRED')
                UNION ALL
                SELECT b.batch_id FROM batches b JOIN tasks t USING(task_id)
                WHERE t.provider=? AND b.state='PENDING' AND b.lost IS NULL
                LIMIT ?)""", (provider, provider, self.limit)).fetchone()[0]
        added = 0
        while pending and added < min(self.limit-depth, demand):
            item = pending[-1]
            prepared = prepare(hub, index.key, provider, item, self.history)
            with database(hub.path, write=True) as db:
                result = hub.register(db, prepared)
            pending.pop()
            added += int(bool(result["created"]) and result["state"] == "READY")
        return added

    def _step(self, key, index, pool):
        if key in self.problems:
            return self.problems[key], 0
        if time.monotonic() < self.next_check.get(key, 0):
            return "waiting", 0
        if key not in self.pending:
            if key not in self.futures:
                if self.acquire and not any(p.exists() for p in (index.journal, index.snapshot, index.review)):
                    from . import gate
                    hub = index.control
                    with database(hub.path) as db:
                        db.execute("BEGIN")
                        request = dict(index._request()["discovery"], provider=index.provider)
                        demand, reason = gate._demand(hub, db, hub.clock(), request, observe_pages=True)
                    if not demand:
                        return reason, 0
                self.futures[key] = pool.submit(index.read, acquire=self.acquire)
            if not self.futures[key].done():
                return "reading", 0
            body = self.futures.pop(key).result()
            if not body:
                reason = getattr(index, "wait_reason", "missing_index")
                delay = 1 if reason in ("no_online_capacity", "buffered") else max(1, index.wait)
                self.next_check[key] = time.monotonic() + delay
                return reason, 0
            links = candidates(key, body)
            require(links, "index contains no recognized entries")
            self.pending[key] = [r for r in reversed(links) if r["url"] not in self.exclude]
        pending = self.pending[key]
        if not pending:
            return 0, 0
        with collector_lock(index.state/"fill"):
            count = self._fill(index, pending)
        return len(pending), count

    def tick(self, pool):
        added, status = {}, {}
        for key, index in self.indexes.items():
            try:
                status[key], count = self._step(key, index, pool)
                if key in self.pending:
                    added[key] = count
            except ValueError as exc:
                # A schema or custody problem needs review, not a fresh GET.
                status[key] = self.problems[key] = "review_needed: " + str(exc)
            except (OSError, CollectorBusy, sqlite3.OperationalError) as exc:
                self.next_check[key] = time.monotonic() + 30
                status[key] = "unavailable: " + type(exc).__name__
        return dict(state="feeding" if any(status.values()) else "exhausted",
                    pending=status, created=added)
