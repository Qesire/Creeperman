"""Independent, witnessed directory indexes feeding native D140 downloads.

Each index has one immutable receipt in this campaign. The index
only selects a potential original; it cannot confer a website year.
"""
from __future__ import annotations

import base64
from collections import Counter, deque
from statistics import median
from datetime import date
import hashlib
from html.parser import HTMLParser
import io
from pathlib import Path
import re
import sqlite3
import time
from urllib.parse import urljoin, urlsplit, urlunsplit
from weakref import WeakSet

from .. import source_semantics
from ..source_network import ROBOTS_BYTES
from ..locking import CollectorBusy, collector_lock
from . import dlib_features, edu_sites, education_catalog, historical_indexes as historical, issue_catalogs
from . import announcement_calendar, daily_sites, infowatch, site_awards, web_columns, web_journals, winner_lists
from . import press_archive, project_announcements, reference_guides, resource_archives, tidbits_archive, web_awards
from . import crln_archive, debian_issues, ioad, na_archive, uk_surveys, w3_news, watch_columns, watch_periods
from .acquire import Acquisition, PeerBackoff, Stop, open_source
from .common import MIB, database, decode, fingerprint, integer, require, save
from .discover import Owner, _empty
from .lsm_directory import ARCHIVE

_BOTANY_ROOT = historical.ROOTS["botany"].removesuffix("index.shtml")
_BOTANY_KEY = "learned-" + fingerprint(_BOTANY_ROOT)

_ADAPTERS = {key: module for module in (reference_guides, resource_archives, web_awards, project_announcements,
                                        press_archive, announcement_calendar, infowatch, web_columns,
                                        winner_lists, site_awards, daily_sites, web_journals)
             for key in module.ROOTS}
_GUIDES = {key: module.ROOTS[key] for key, module in _ADAPTERS.items()}
_GUIDES["tidbits"] = tidbits_archive.ROOT
INDEXES = {
    **_GUIDES,
    **historical.ROOTS,
    **education_catalog.INDEXES,
    **issue_catalogs.CATALOGS,
    **issue_catalogs.PAGES,
    **{next_key: historical.ROOTS[k]+"?page=1" for next_key, k in historical.CONTINUATIONS.items()},
    "lsm": ARCHIVE,
    "impress": "https://internet.watch.impress.co.jp/www/backno/kikaku.htm",
    "education": education_catalog.LEGACY,
    "watchspecial": watch_periods.SPECIAL,
    "uksearch": uk_surveys.ROOT,
    **watch_periods.CATALOGS,
    **watch_periods.PAGES,
    **education_catalog.CATALOGS,
    **education_catalog.PAGES,
    **edu_sites.CATALOGS,
    **edu_sites.PAGES,
    **na_archive.CATALOGS,
    **na_archive.PAGES,
    **watch_columns.CATALOGS,
    **watch_columns.PAGES,
    "crln": crln_archive.ROOT,
    "seltzer": ioad.ROOT,
    **debian_issues.ROOTS,
    **w3_news.ROOTS,
    **w3_news.PAGES,
}
_ARCHIVES = (issue_catalogs, education_catalog, watch_periods, edu_sites, na_archive, watch_columns)
CATALOGS = {k: mod for mod in _ARCHIVES for k in mod.CATALOGS}
# An intermediate table of contents can itself contain complete, dated entries.
PAGES = {k for mod in _ARCHIVES for k in mod.PAGES} | {"edusitearchive", "watchdaily"} | w3_news.PAGES.keys()


def index_hops(key, *, forecast=False):
    """Separate the estimated cold path from the minimum fundable chain."""
    if key in _GUIDES:
        return 2 if key == "tidbits" else _ADAPTERS[key].HOPS[key]
    if key == "crln":
        # The recorded archive first reached a target issue on page six.
        # Predict those five extra Next hops, but never reserve their cost,
        # require them to be funded, synthesize links or stop there.
        return 3 + (5 if forecast else 0)
    return 3 if key == "edusites" else 2 if key in CATALOGS else 1


def remaining_hops(index, *, forecast=False):
    if index.key.startswith("document-"):
        return 0
    if index.key.startswith("delorie-"):
        return announcement_calendar.remaining(index.url) or 1
    if index.key.startswith("learned-"):
        from . import cpcw_calendar, pcwatch_calendar, serial_calendar
        if index.url.startswith("https://"+cpcw_calendar.HOST+cpcw_calendar.BASE):
            match = re.fullmatch(cpcw_calendar.PATH, urlsplit(index.url).path)
            if match:
                return 1 if match[2] else 2 if match[1] else 3
        if index.url == pcwatch_calendar.ROOT:
            return 2
        if index.url in serial_calendar.ROOTS:
            return 1
        if resource_archives.listinfo(index.url):
            return 3
        if resource_archives.calendar(index.url):
            return 2
    return index_hops(index.key, forecast=forecast)


def index_requests(key):
    # Oklahoma serves its rules via one same-origin HTTP redirect. The Hub
    # still checks the provider ceiling and reserves all physical requests.
    return 3 if key in ("botany", _BOTANY_KEY) else 2


def original_requests(key):
    return 3 if key in ("education", "ariadne") else index_requests(key)


def request_reservation(hub, provider, minimum):
    """A registered service can have additional paid hops on every page.

    Existing static discovery ceilings often cover other kinds of searches.
    Keep their per-page reservations unchanged. A dynamic entry is specific
    to directories and supplies the total, including any robots redirects.
    """
    registry = getattr(hub, "directory_registry", None)
    if registry and provider not in registry.base:
        return max(minimum, hub.discovery["providers"][provider]["requests_max"])
    return minimum


def index_url(hub, key):
    if isinstance(key, str):
        return INDEXES.get(key) or getattr(hub, "_learned_indexes", {}).get(key)
    return None


def _family(page):
    family = page.partition("-")[0]
    if family in _GUIDES:
        return family
    if page.startswith("crln-"):
        return "crln"
    if page.startswith(("learned-", "document-")):
        return "datedarchive"
    if page in debian_issues.ROOTS:
        return "debian"
    if page in w3_news.ROOTS or page in w3_news.PAGES:
        return "w3news"
    if page in na_archive.CATALOGS or page in na_archive.PAGES:
        return "naarchive"
    if page in watch_columns.CATALOGS or page in watch_columns.PAGES:
        return "watchcolumns"
    if page in edu_sites.CATALOGS or page in edu_sites.PAGES:
        return "edusites"
    if page == "watchspecial":
        return "impress"
    if page in watch_periods.CATALOGS or page in watch_periods.PAGES:
        return watch_periods.family(page)
    if page in education_catalog.INDEXES or page in education_catalog.PAGES or page in education_catalog.CATALOGS:
        return "education"
    if page in issue_catalogs.ISSUES:
        return issue_catalogs.ISSUES[page][0]
    return historical.CONTINUATIONS.get(page, page)


class Index(Owner):
    """Reserve robots + listing together. Publish after a non-late confirmation."""

    def __init__(self, hub, root, key, provider, *, opener=open_source, agent="Creeperman-D140", document=None):
        self.document = document
        url = document["url"] if document else index_url(hub, key)
        cfg = hub.discovery
        require(url and hub.kind == "recorded" and cfg and provider in cfg["providers"]
                and urlsplit(url).hostname in hub.providers[provider]["hosts"],
                "unregistered directory provider")
        self.key, self.url, self.provider = key, url, provider
        self.kind = hub.kind
        self.formats = ["text" if key == "lsm" else "html"]
        self.routes = {provider: dict(provider=provider, output_max_bytes=8*MIB, bytes_max=4*MIB)}
        super().__init__(root/key, hub, self, node=cfg["node"], kind=hub.kind, lane="pages",
                         limits=hub.limits, opener=opener, clock=hub.clock, agent=agent)
        self.snapshot = self.state/"index.json"
        # When a previously generic lead gains a specialist, the canonical
        # key changes. Replay its prior receipt in place. Grant ownership
        # and content are checked again by _verified before parsing.
        self.prior_state = None
        if _family(key) in _GUIDES and not self.snapshot.exists():
            self.prior_state = root/("learned-"+fingerprint(url))
            prior = self.prior_state/"index.json"
            if prior.is_file():
                self.snapshot = prior
        # This hint only orders work within a provider. The reader still
        # checks current journal state and verifies every receipt.
        self.restored = self.snapshot.is_file()
        self.review = self.state/"review.json"
        self.withdrawn = False
        self.last_failure = None
        self._robots_retry = 0

    def _retry(self, phase, reason, cost, indicated):
        # A failing rules endpoint must not consume a connection every
        # fallback interval while the owner is looking for other suppliers.
        # Use the ordinary service floor on first failure. An explicit server
        # signal or a successful rules lookup ends the local failure streak.
        wait = cost.get("retry_after_s", 0)
        if phase == "robots" and reason in ("service_backoff_503", "service_backoff_429",
                                             "service_backoff_202") and not indicated:
            period = self.control.providers[self.provider]["window_seconds"]
            self._robots_retry = max(wait, min(period, 2*self._robots_retry))
            cost["retry_after_s"] = self._robots_retry
            return self._robots_retry
        self._robots_retry = 0
        return wait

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
        self.snapshot = self.state/"index.json"
        save(self.snapshot, item)

    def _expanded_grant(self, item):
        reason = item.get("blocked")
        if (reason not in ("request_grant_exhausted", "oversized_response", "no_budget_for_eof_check")
                or item.get("url") != self.url):
            return False
        allowed = request_reservation(self.control, self.provider, index_requests(self.key))
        if allowed > self.control.discovery["providers"][self.provider]["requests_max"]:
            return False
        with database(self.control.path) as db:
            receipt = db.execute("""SELECT requests_max,bytes_max,cost FROM discovery_attempts
                WHERE attempt_id=? AND provider=? AND node_id=? AND url_sha256=? AND lane='pages'
                AND reason=? AND reported<expires""",
                (item.get("attempt_id"), self.provider, self.node, fingerprint(self.url), reason)).fetchone()
        if not receipt:
            return False
        if reason == "request_grant_exhausted":
            return receipt[0] < allowed
        # Older readers stopped at 1 MiB even on a larger grant. Only
        # reconsider a legacy two-request read, or an explicitly identified
        # page (never a robots refusal), under a larger usable ceiling.
        cost = decode(receipt[2])
        if "phase" not in item:
            # A redirected robots response can itself be the second 200.
            # Legacy header-only refusals do not prove which phase failed.
            if (receipt[0] != 2 or cost["requests"] != 2 or cost.get("last_status") != 200
                    or cost["bytes"] <= ROBOTS_BYTES + 1):
                return False
            previous = min(MIB, receipt[1])
        else:
            if item["phase"] != "index":
                return False
            previous = min(receipt[1], integer(item["index_limit"], 1))
        return not cost["unknown"] and previous < self._index_limit(
            self.control.discovery["providers"][self.provider]["bytes_max"])

    def _index_limit(self, reservation):
        return min(reservation, self.limits.uncompressed)

    def _reconsider(self, path, acquire):
        item = decode(path.read_bytes())
        reason = item.get("blocked")
        require(isinstance(reason, str), "incomplete directory review")
        if not acquire or self.withdrawn or not self._expanded_grant(item):
            raise ValueError("blocked directory index " + reason)
        path.replace(path.with_name("review-"+fingerprint(item)+".json"))

    def read(self, *, acquire=False):
        require(not self.document, "a reviewed original cannot request a directory grant")
        with collector_lock(self.state/"turn"):
            self.recover(publish=self._publish)
            if self.review.exists():
                self._reconsider(self.review, acquire)
            if self.prior_state and self.prior_state.is_dir():
                with collector_lock(self.prior_state/"turn"):
                    require(not (self.prior_state/self.journal.name).exists(), "unresolved prior directory index")
                    prior = self.prior_state/self.review.name
                    if prior.exists():
                        self._reconsider(prior, acquire)
            if self.snapshot.exists():
                return self._verified(decode(self.snapshot.read_bytes()))
            if not acquire or self.withdrawn:
                return None
            require(self.control.discovery["providers"][self.provider]["requests_max"] >= index_requests(self.key),
                    "budget directory robots check")
            request = self._request(self.url)
            request["discovery"]["directory_index"] = self.key
            save(self.journal, {"phase": "CLAIM", "request": request})
            grant = self._claim(request)
            if not grant:
                return None
            if self.withdrawn:
                # The profile changed while the claim was in progress.
                # Reconcile the granted reservation without starting HTTP.
                self._record(grant, _empty(), "interrupted_before_http", phase="REPORT")
                self.recover(publish=self._publish)
                return None
            cost, started = _empty(), time.monotonic()

            def debit(value):
                self._record(grant, value, "interrupted", phase="RUN")

            debit(cost)
            out = io.BytesIO()
            body = publication = None
            try:
                # The controller may have learned of a refusal after issuing
                # this grant. Read a fresh local snapshot at each send, with
                # no RPC and no read transaction spanning a network wait.
                with database(self.control.path) as db:
                    db.execute("PRAGMA query_only=ON")

                    def cooldown():
                        try:
                            row = db.execute("SELECT next_epoch FROM providers WHERE provider=?",
                                             (self.provider,)).fetchone()
                        except sqlite3.OperationalError:
                            return None
                        # busy_until includes this index's own reservation.
                        return max(0, row[0] - self.clock()) if row else None

                    tx = Acquisition(dict(grant=grant, data_kind=self.kind), cost, debit, agent=self.agent,
                                     clock=self.clock, timeout=self.limits.timeout, opener=self.opener,
                                     controller=self.control, local_cooldown=cooldown)
                    tx.read(self.url, out, self._index_limit(grant["bytes_max"]), redirects=False)
                body = out.getvalue()
                if not body:
                    body = None
                    raise Stop("empty_directory_index", "blocked")
                publication = dict(url=self.url, attempt_id=grant["attempt_id"],
                                   content=base64.b64encode(body).decode("ascii"))
                reason = "directory_index_received"
                self.last_failure = None
                self._robots_retry = 0
            except Stop as exc:
                reason = self.wait_reason = exc.reason
                if not isinstance(exc, PeerBackoff):
                    self.last_failure = dict(phase=getattr(tx, "phase", "index"), reason=reason)
                if exc.outcome == "blocked":
                    publication = dict(url=self.url, attempt_id=grant["attempt_id"], blocked=reason)
                    if reason in ("oversized_response", "no_budget_for_eof_check"):
                        publication.update(phase=tx.phase, index_limit=self._index_limit(grant["bytes_max"]))
                if isinstance(exc, PeerBackoff):
                    self.wait = exc.remaining
                    if self.wait:
                        self.wait_reason = "cooldown"
                else:
                    delay = self._retry(self.last_failure["phase"], reason, cost,
                                        getattr(tx, "retry_indicated", False))
                    self.wait = delay if delay else 30
            cost["elapsed_ms"] = round((time.monotonic()-started)*1000)
            self._record(grant, cost, reason, phase="REPORT", response=body, publication=publication)
            self.recover(publish=self._publish)
            if self.review.exists():
                raise ValueError("blocked directory index " + reason)
            return body


class _Links(HTMLParser):
    def __init__(self, key):
        super().__init__()
        self.key = key
        self.items = []
        self.section = self.link = self.toc = None
        self.year_cell = False
        self.previous = ""

    def handle_starttag(self, tag, attrs):
        if self.key == "adminet" and tag in ("tr", "th", "td"):
            self.year_cell = tag == "th"
            if tag != "td":
                self.section = None
        if tag == "a":
            fields = dict(attrs)
            section = fields.get("name") or ""
            if self.key == "gazette":
                self.toc = re.fullmatch(r"toc([0-9]{1,3})", section)
                if self.toc:
                    self.section = None
            elif self.key not in ("botany", "adminet") and re.fullmatch(r"\d{4}", section):
                self.section = int(section)
            self.link = None
            if fields.get("href") and sum(k == "href" for k, _ in attrs) == 1:
                self.link = [self.getpos(), self.section, self.previous, fields["href"], ""]

    def handle_endtag(self, tag):
        if self.key == "adminet" and tag in ("tr", "th", "table"):
            self.year_cell = False
            if tag != "th":
                self.section = None
        if tag == "a":
            self.toc = None
        if tag == "a" and self.link:
            self.items.append(self.link)
            self.link = None

    def handle_data(self, text):
        if self.year_cell and text.strip():
            self.section = int(text) if re.fullmatch(r"199[6-9]|200[01]", text.strip()) else None
        if self.key == "botany" and not self.link:
            year = re.search(r"\b([12][0-9]{3})\s*:?\s*$", text)
            if year:
                self.section = int(year[1])
        if self.toc and "Table of Contents" in text:
            issue = re.search(r"Issue #(\d+)", text)
            year = re.search(r"\b(199[6-9]|200[01])\b", text)
            if issue and year and int(issue[1]) == int(self.toc[1]):
                self.section = (int(issue[1]), int(year[1]))
        if self.link:
            self.link[-1] += text
        if text.strip():
            self.previous = text.strip()


def candidates(key, body, *, next_pages=None, include_collections=True):
    """Search observed links, binding article and edition dates to their indexes."""
    if key == "seltzer":
        return ioad.candidates(body)
    if key in debian_issues.ROOTS:
        return debian_issues.candidates(key, body)
    if key in w3_news.ROOTS or key in w3_news.PAGES:
        return w3_news.candidates(key, body, next_pages)
    if key in na_archive.PAGES:
        return na_archive.candidates(key, body)
    if key in watch_columns.PAGES:
        return watch_columns.candidates(key, body)
    if key == "uksearch":
        return uk_surveys.candidates(body)
    if key in edu_sites.PAGES:
        return edu_sites.candidates(key, body)
    if key in watch_periods.PAGES:
        return watch_periods.candidates(key, body)
    if key in education_catalog.INDEXES or key in education_catalog.PAGES:
        return education_catalog.candidates(key, body)
    # Both public spellings resolve relative monthly links identically.
    # Keep the actual approved root and its receipt in every locator.
    base = _BOTANY_ROOT if key == _BOTANY_KEY else INDEXES[key]
    if key == _BOTANY_KEY:
        key = "botany"
    page_key = key
    key = _family(page_key)
    parser = _Links(key)
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError:
        text = body.decode("cp932" if key in ("impress", "arsvi", "watchday", "watchcolumns") else "latin1")
    if page_key in CATALOGS:
        observed = CATALOGS[page_key].children(page_key, text)
        if page_key == "watchcolumn":
            observed.update(watch_columns.children(page_key, text))
        if next_pages is not None:
            next_pages.update(observed)
        if page_key == "watchdaily":
            return watch_columns.candidates(page_key, body)
        return []
    if page_key == "watchspecial":
        require(re.search(r"<title>\s*特集バックナンバー\s*</title>", text, re.I), "wrong Watch features")
    historical.check_index(page_key, text)
    parser.feed(text)
    parser.close()
    if key == "education":
        require(re.search(r"<title>May, 1999 \| Education World</title>", text, re.I),
                "wrong review issue")
    index_hash = hashlib.sha256(body).hexdigest()
    found = {}
    for pos, section, before, href, label in parser.items:
        if (next_pages is not None and page_key == key and key in historical.SUBJECTS
                and href == urlsplit(base).path+"?page=1" and label.strip().casefold() == "next ›"):
            next_pages.add(key+"2")
        target = href
        if key in historical.DLIB:
            if not historical.dlib_link(page_key, href, label):
                continue
            target = href.split("#")[0]
        if not label.strip() or re.search(r"[\x00-\x20\\#?]", target):
            continue
        try:
            parsed = urlsplit(urljoin(base, target))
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
        if key in historical.ROOTS:
            years = historical.years(key, url, label, before, section)
            if not years:
                continue
            found[url] = dict(url=url, rank=historical.ROUTES[key][1], years=list(years), index_sha256=index_hash,
                              index=base, href=href, position=list(pos), title=" ".join(label.split()))
            continue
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
            day = watch_periods.issue(url, include_digest=False)
            if not day or watch_periods.daily_issue(url):
                continue
            year = day.year
            if section != year or not before.endswith(f"【{day.month}月{day.day}日】"):
                continue
            # Prefer curated lists over general features.
            if re.search("プロバイダー|名産品|就職|公式サイト|ISP", label, re.I):
                rank = 3
            elif page_key == "watchspecial" and re.search(
                    "ページ|サイト|サーバー|ショッピング|電脳商店街|モール|データベース|検索|オークション|オンライン書店", label):
                rank = 2
            elif re.search("リンク集|サイト集|サイト一覧", label):
                rank = 2
            else:
                continue
        if 1996 <= year <= 2001:
            found[url] = dict(url=url, rank=rank, year=year, index_sha256=index_hash,
                              index=base, href=href, position=list(pos), title=label.strip())
    if include_collections and page_key in issue_catalogs.ISSUES:
        for lead in dlib_features.candidates(page_key, body):
            found.setdefault(lead["url"], lead)
    if include_collections and page_key == "webby00":
        if lead := issue_catalogs.webby_nominees(text, index_hash):
            found.setdefault(lead["url"], lead)
    return sorted(found.values(), key=lambda item: -item["rank"])


def prepare(hub, key, provider, item, history=None):
    url = item["url"]
    record = dict(kind="file_descriptor", identity=url, url=url,
                  metadata_locator=item["index"]+"#"+fingerprint(item))
    catalog = None
    if "collection_coverage" in item:
        # A series can overlap the target period without dating any member.
        record.update(record_id=item["index"], metadata_relation="collection_member")
        catalog = dict(kind="collection_record", identity=item["index"], url=item["index"],
                       metadata_locator=item["index"]+"#"+item["index_sha256"],
                       temporalCoverage=[item["collection_coverage"]])
    else:
        record["temporalCoverage"] = [str(y) for y in (item["years"] if "years" in item else [item["year"]])]
    semantics = source_semantics.describe(record, catalog=catalog)
    source = dict(source_id=key+"-"+fingerprint(url)[:24], source_url=url,
                  origin_family=key, source_role="original", source_semantics=semantics,
                  format="text" if key == "lsm" else "html")
    if key in ("lsm", "ncsa", "adminet", "lwn", "djsmap", "notess", "muse", "gwb",
               "artnet", "iisc", "geocities"):
        source["charset"] = "iso-8859-1"
    elif key == "arsvi" or urlsplit(url).hostname == "internet.watch.impress.co.jp":
        source["charset"] = "cp932"
    elif urlsplit(url).hostname == "e-info.org.tw" and urlsplit(url).path.startswith(("/2000/", "/2001/")):
        source["charset"] = "cp950"
    return hub.prepare(source, provider=provider, transport="https", contract="directory-"+key+"-v1",
                       priority=item["rank"], requests_max=request_reservation(hub, provider, original_requests(key)),
                       bytes_max=4*MIB, input_max_bytes=3*MIB,
                       output_max_bytes=8*MIB, history_db=history)


def registered_roots(hub):
    """Discover supported roots only under the Hub's explicitly granted hostnames."""
    by_host = {host: name for name in hub.discovery["providers"] for host in hub.providers[name]["hosts"]}
    roots = {}
    for key, url in INDEXES.items():
        if key in PAGES or key in historical.CONTINUATIONS:
            continue
        name = by_host.get(urlsplit(url).hostname)
        if name and hub.discovery["providers"][name]["requests_max"] >= index_requests(key):
            roots[key] = name
    return roots


def _page_group(roots, key):
    family = key.partition("-")[0]
    return family if family == "crln" or family in _GUIDES else roots.get(key)


def review_root(key):
    """Allow known edition parsers and their calendar parents, never an entire host."""
    from .historical_review import PARSERS
    return key == _BOTANY_KEY or key in issue_catalogs.CATALOGS or _family(key) in PARSERS


def review_item(key, item):
    from . import historical_review
    family = item.get("origin_family", _family(key))
    if family not in historical_review.PARSERS:
        return False
    route = historical_review.identify(item["url"])
    return route == ("review_required", (historical_review.PARSERS[family].RECIPE,))


class Feed:
    """One lookahead buffer per provider, continuously consumed by the normal claim path."""

    def __init__(self, hub, root, *, providers, max_pending=None, history=None, acquire=False,
                 agent="Creeperman-D140", opener=open_source, exclude=(), standby=(), include_collections=True,
                 expand_registered=False, growth=None, exclude_sha256=(), review_only=False):
        require(hub.publisher and isinstance(providers, dict) and (providers or growth)
                and set(providers) <= INDEXES.keys()
                and not set(providers).intersection(historical.CONTINUATIONS.keys() | PAGES),
                "expected registered directory roots")
        require(type(expand_registered) is bool and type(include_collections) is bool, "invalid pool options")
        require(isinstance(standby, (list, tuple)) and all(isinstance(k, str) for k in standby),
                "expected independent standby providers")
        if expand_registered:
            extra = registered_roots(hub)
            if hub.directory_registry:
                # Approval covers exact hosts. A dynamic service still needs a
                # witnessed URL, including after a restart with expanded roots.
                extra = {k: v for k, v in extra.items() if v not in hub.directory_registry.names}
            # Previously unconfigured services join the forecast queue. Archives
            # sharing a host never receive a separate allowance or activation.
            cold = sorted(set(extra.values()) - set(providers.values()) - set(standby))
            standby = [*standby, *cold]
            providers = {**providers, **{k: name for k, name in extra.items() if k not in providers}}
        # A publication may use several hosts under one service clock.
        # Each physical host still has exactly one registered budget owner.
        owners = {host: name for name, cfg in hub.providers.items() for host in cfg["hosts"]}
        require(all(owners.get(urlsplit(INDEXES[key]).hostname) == name
                    for key, name in providers.items()), "one provider per directory host")
        require(len(standby) == len(set(standby)) and set(standby) <= set(providers.values()),
                "expected independent standby providers")
        require(type(review_only) is bool, "expected boolean review_only")
        self.review_only = review_only
        if review_only:
            providers = {k: v for k, v in providers.items() if review_root(k)}
            standby = [v for v in standby if v in providers.values()]
        self.standby = list(standby) if acquire else []
        self.forecasting = bool(acquire and (standby or expand_registered or growth))
        self.root = root
        self.indexes = {k: Index(hub, root, k, p, opener=opener, agent=agent) for k, p in providers.items()}
        self.auto_pending = max_pending is None and hub.discovery["auto_pending"]
        if max_pending is None:
            # The safety budget covers leases and unacknowledged segments too.
            # A separate 2*high cap can leave zero runway at a wider origin.
            max_pending = hub.discovery["max_pending"]
        self.limit = integer(max_pending, 1, hub.discovery["max_pending"])
        self._pass_times = deque(maxlen=5)
        self.inventory = {}
        self.history, self.acquire = history, acquire
        self.include_collections = include_collections
        self.exclude = set(exclude)
        # Sealed campaigns can retain hashes after expiring raw URLs.
        # These hashes cover UTF-8 URL bytes, unlike the JSON profile IDs.
        from .common import digest
        self.exclude_sha256 = {digest(h) for h in exclude_sha256}
        self.pending, self.next_check, self.futures = {}, {}, {}
        self.problems = {}
        self._readers = set()
        self._turns = {}
        self._untried_since = {}
        # A fast consumer may empty a provider between two forecasts.
        self.productive = set()
        self._sequence = 0
        self.cooldowns = {}
        self.hub, self.agent, self.opener = hub, agent, opener
        self.growth, self.revision, self.profile_error = growth, None, None
        self.catalog_error = None
        self._index_refs = {}
        self._review = {}
        self._dirty_review = (self.root/"index-prospects.json").is_file()
        self._review_count = 0
        self._owners = owners
        self.registry_error = None
        self._registry_revision = None
        self._grants = {}
        self._peer_hosts = {}
        self.yields, self.prior_urls, self.witnesses = {}, set(), {}
        self.strategies, self.feedback = {}, {}
        from .directory_prior import read
        self.priors = read(Path(root).parent / "work-prior.json").get("providers", {})
        self.credits = {}
        self.credit_check = 0
        self.search_planner = None
        self.learned_roots = {}
        self.journal_pages = {"crln": ("archive", {"url": crln_archive.ROOT})} if "crln" in providers else {}
        self.page_sizes = {}
        # Multiple feeds may replay the same witnessed continuation on one
        # Frontier. A profile can withdraw only its own activation.
        if not hasattr(hub, "_directory_feeds"):
            hub._directory_feeds = WeakSet()
        hub._directory_feeds.add(self)
        if growth is not None:
            require(isinstance(growth, dict) and set(growth) - {"catalogs", "index_links"} == {"profile", "providers"}
                    and type(growth.get("index_links", True)) is bool
                    and isinstance(growth["providers"], list)
                    and all(isinstance(name, str) and name in hub.discovery["providers"]
                            and hub.discovery["providers"][name]["requests_max"] >= 2
                            for name in growth["providers"]), "invalid directory growth scope")
            if growth.get("index_links", True):
                from .directory_growth import _specialists
                self._specialists = _specialists()
            self._refresh()

    def _excluded(self, url):
        return url in self.exclude or bool(self.exclude_sha256 and
                                           hashlib.sha256(url.encode()).hexdigest() in self.exclude_sha256)

    def _index_links(self, index, body):
        """Expand paid pages even if their own issue parser finds no work."""
        if not self.growth or not self.growth.get("index_links", True) or self.profile_error:
            return
        from .index_leads import partition
        candidates, review = partition(index, body, self._peer_hosts, self._specialists, owners=self._owners)
        parent = self.learned_roots.get(index.key)
        for url, witness in review.items():
            if fingerprint(url) not in self.prior_urls and not self._excluded(url):
                self._review.setdefault(parent, {}).setdefault(url, witness)
                self._dirty_review = True
        if not candidates:
            return
        edges = self._index_refs.setdefault(parent, {})
        fresh = {}
        for url, route in candidates.items():
            identity = fingerprint(url)
            if identity in self.prior_urls or self._excluded(url):
                continue
            origin = "learned-" + identity
            if origin not in edges:
                edges[origin] = fresh[origin] = route
        if fresh:
            size = len(self.indexes)
            self._add_roots(fresh, self.yields)
            return len(self.indexes) > size
        return False

    def _reachable(self, learned, seen):
        # The fixed roots (None) and current local approvals are the only
        # seeds. Cross-references in a withdrawn cycle cannot keep it alive.
        queue = [None, *learned]
        for parent in queue:
            # Recheck a paid witness only while its parent is still reachable.
            # The review file is output only. Restart replays verified indexes.
            for url, witness in list(self._review.get(parent, {}).items()):
                service = self._peer_hosts.get(urlsplit(url).hostname)
                if service or fingerprint(url) in seen:
                    del self._review[parent][url]
                    self._dirty_review = True
                    if service and service != witness["provider"] and fingerprint(url) not in seen:
                        origin = "learned-" + fingerprint(url)
                        self._index_refs.setdefault(parent, {})[origin] = service, witness
            for origin, route in self._index_refs.get(parent, {}).items():
                if origin not in learned and fingerprint(route[1]["url"]) not in seen:
                    learned[origin] = route
                    queue.append(origin)
        self._index_refs = {k: v for k, v in self._index_refs.items() if k is None or k in learned}

        for parent in list(self._review):
            if parent is not None and parent not in learned:
                del self._review[parent]
                self._dirty_review = True

    def _publish_review(self, forecast):
        if self.acquire and (self.feedback or self.search_planner):
            from .directory_search import Planner
            if self.search_planner is None:
                self.search_planner = Planner(self.root)
            if self.feedback:
                forecast["strategy"] = self.feedback
            try:
                forecast["search"] = self.search_planner.publish(forecast if self.feedback else {})
            except OSError as exc:
                forecast["search_error"] = type(exc).__name__
        if not self.growth or not self.growth.get("index_links", True):
            return
        if self._dirty_review:
            # A URL can have several independent parents. Keep the edges in
            # memory but publish just one representative per URL for review.
            unique = {u: w for group in self._review.values() for u, w in group.items()}
            rows = [dict(w, status="outside_scope" if urlsplit(u).hostname in self._owners else "unregistered")
                    for u, w in sorted(unique.items())]
            self._review_count = len(rows)
            try:
                save(self.root/"index-prospects.json", dict(schema="d140.index-prospects.v1", leads=rows),
                     replace=True)
                self._dirty_review = False
            except OSError as exc:
                forecast["review_error"] = type(exc).__name__
        forecast["pending_index_leads"] = self._review_count

    def _revision(self):
        def stamp(path):
            try:
                info = Path(path).stat()
                return info.st_ino, info.st_size, info.st_mtime_ns
            except OSError:
                return None
        registry = self.hub.directory_registry
        result = (stamp(registry.path) if registry else None,
                  *(stamp(self.growth[key]) for key in ("profile", "catalogs") if key in self.growth))
        if self.review_only and "catalogs" in self.growth:
            result += (stamp(Path(self.growth["catalogs"]).with_name("rule-catalogs.json")),)
        return result

    def profile_changed(self):
        """A local atomic replacement wakes a drained feed without any RPC or GET."""
        if self.growth is None:
            return False
        return self._revision() != self.revision

    def _refresh(self):
        revision = self._revision()
        # Retry a concurrent publication once. If the registry or catalog
        # moves again, retain the current routes and leave the next poll due.
        for retry_profile in (True, False):
            if revision == self.revision:
                return
            revision = self._refresh_once(revision, retry_profile=retry_profile)
            if revision is None:
                return

    def _refresh_once(self, revision, *, retry_profile):
        """Return the new stamps only when the read crossed a replacement."""
        from . import directory_growth

        path = Path(self.growth["profile"])
        try:
            registry = self.hub.directory_registry
            allowed = self.growth["providers"]
            if registry:
                if revision[0] != self._registry_revision:
                    try:
                        registry.refresh(self.hub)
                        limits = self.hub.discovery["providers"]
                        for key, error in list(self.problems.items()):
                            name = self.indexes[key].provider
                            if (name in self._grants and limits[name] != self._grants[name]
                                    and error.startswith(("review_needed: blocked directory index ",
                                                          "review_needed: budget directory robots check"))):
                                self.problems.pop(key)
                        self._grants = limits
                        self.registry_error = None
                    except sqlite3.OperationalError as exc:
                        # Retry a contended controller write on the next poll.
                        self.registry_error = type(exc).__name__
                        return
                    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError) as exc:
                        # A rejected update cannot stop previously approved work.
                        self.registry_error = type(exc).__name__
                    self._registry_revision = revision[0]
                allowed = [*allowed, *registry.names]
                self._owners = {h: n for n, rule in self.hub.providers.items() for h in rule["hosts"]}
            if self.growth.get("index_links", True):
                self._peer_hosts = {h: n for n in allowed for h in self.hub.providers[n]["hosts"]}
            stats, seen, learned = directory_growth.profile(path, self.hub, allowed)
        except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError) as exc:
            current = self._revision()
            if current[:2] != revision[:2]:
                return current
            if self.revision is None and not self.profile_error:
                raise
            # Invalidate learned grants without disrupting registered catalogs.
            self.profile_error = type(exc).__name__
            stats, seen, learned, revision = self.yields, self.prior_urls, {}, None
        strategies = {}
        catalog_error = None
        if revision is not None and "catalogs" in self.growth:
            try:
                extra = directory_growth.catalogs(Path(self.growth["catalogs"]), self.hub,
                                                  allowed, seen, strategies=strategies)
                for key, route in extra.items():
                    learned.setdefault(key, route)
                rule_path = Path(self.growth["catalogs"]).with_name("rule-catalogs.json")
                if self.review_only and rule_path.is_file():
                    from .directory_rulebook import roots
                    recognized = roots()
                    auto = directory_growth.catalogs(rule_path,self.hub,allowed,seen)
                    for key,(provider,witness) in auto.items():
                        if witness["url"] in recognized and "document" not in witness:
                            learned.setdefault(key,(provider,witness))
                            strategies.setdefault(provider,"review")
            except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
                # A broken handoff cannot withdraw independently witnessed roots.
                catalog_error = type(exc).__name__
        if revision is not None:
            # Approval precedes publication. Recheck both files before applying
            # even a successful read: an obsolete empty catalog revokes work.
            current = self._revision()
            if current[0] != revision[0] or current[2:] != revision[2:]:
                return current
            # A valid profile is independent. Accept its second snapshot even
            # while receipts keep arriving, retaining its stamp for the next poll.
            if retry_profile and current[1] != revision[1]:
                return current
            self.catalog_error = catalog_error
            self.profile_error = None
            # A reviewed original takes precedence over a link to that URL
            # from a profile or a newly replayed directory.
            documents = {w["url"] for _, w in learned.values() if "document" in w}
            self._reachable(learned, seen)
            learned = {key: route for key, route in learned.items()
                       if not self._excluded(route[1]["url"])
                       and ("document" in route[1] or route[1]["url"] not in documents)}
        # A replacement can withdraw an entire pagination chain. A running
        # reader still finishes its receipt. No new grants or tasks follow it.
        roots = set(learned)
        for key, origin in list(self.learned_roots.items()):
            if origin not in roots:
                if key in self.indexes:
                    self.indexes[key].withdrawn = True
                if not any(key in other.indexes for other in self.hub._directory_feeds if other is not self):
                    self.hub._learned_indexes.pop(key, None)
                self.page_sizes.pop(_page_group(self.learned_roots, key), None)
                if future := self.futures.pop(key, None):
                    future.cancel()  # running transactions still publish locally
                for state in (self.indexes, self.pending, self.next_check, self.problems,
                              self.learned_roots, self.witnesses, self.journal_pages):
                    state.pop(key, None)
        self.strategies = strategies
        self._add_roots(learned, stats)
        self.yields, self.prior_urls, self.revision = stats, seen, revision

    def _add_roots(self, learned, stats):
        from . import directory_yield

        locations = {i.url for i in self.indexes.values()}
        known = {i.provider for i in self.indexes.values()}
        self.standby = [name for name in self.standby if name in known]
        static = {INDEXES[k]: k for k in registered_roots(self.hub)}
        if not hasattr(self.hub, "_learned_indexes"):
            self.hub._learned_indexes = {}
        for origin, (service, witness) in learned.items():
            url = witness["url"]
            if url in locations:
                continue
            key = origin
            document = witness.get("document")
            if self.review_only and not review_root(static.get(url, key)):
                continue
            if document:
                # An original enters normal stock directly. It never adds
                # this URL to the registry of fetchable directory pages.
                self.pending[key] = [document]
            elif url in INDEXES.values():
                # Keep specialized contracts. Continuations require the
                # actual paid parent even when another site mentions them.
                if url not in static:
                    continue
                key = static[url]
                if key == "crln":
                    self.journal_pages[key] = ("archive", {"url": url})
            else:
                self.hub._learned_indexes[key] = url
            # The profile owns activation, not the parser or receipt key.
            # Configured and expanded roots were already in locations.
            self.learned_roots[key] = origin
            self.witnesses[key] = witness
            self.indexes[key] = Index(self.hub, self.root, key, service, opener=self.opener,
                                      agent=self.agent, document=document)
            locations.add(url)
            if self.acquire and service not in known:
                self.standby.append(service)
            known.add(service)
        # Without any confirmed review yield, aggregate acquisition cost
        # alone would push the most productive service to the back on restart.
        proxy = (not self.review_only and bool(self.strategies)
                 and not any(row["distinct_pairs"] for row in stats.values()))
        self.standby = directory_yield.rank(self.standby, stats, delivery=proxy)
        self.feedback = directory_yield.feedback(self.strategies, stats) if self.strategies else {}
        if self.feedback:
            self.standby = directory_yield.explore(self.standby, self.strategies, self.feedback)

    def _demand(self, index):
        from . import gate

        hub = index.control
        with database(hub.path) as db:
            db.execute("BEGIN")
            request = dict(index._request()["discovery"], provider=index.provider, directory_index=index.key)
            return gate._demand(hub, db, hub.clock(), request, observe_pages=True,
                                directory_limit=None if self.auto_pending else self.limit, inventory=self.inventory,
                                refill_s=median(self._pass_times) if len(self._pass_times) >= 3 else 0)

    def _fill(self, index, pending, *, bounded=True, first=False):
        hub, provider = index.control, index.provider
        demand, reason = self._demand(index)
        # A first item can already cross a low watermark of one. Finish the
        # same refill, rechecking current occupancy and disk under the lock.
        if not demand and reason == "buffered" and self._refilling.get(provider):
            from .publication import room
            reading = self.inventory[provider]
            demand = max(0, min(self._refilling[provider], reading["target"] - reading["ready"],
                                reading["limit"] - reading["occupied"], room(hub)))
        if not demand:
            # Every calendar on this host sees the same eligibility and stock.
            self._blocked[provider] = reason
            return 0
        if first and self.inventory[provider]["ready"]:
            self._refilling[provider] = 0
            return 0
        added = scanned = 0
        # Resume a long prefix of already processed originals across ticks
        # so another provider can enqueue while a restarted feed catches up.
        budget = max(16, 2*demand) if bounded else len(pending)
        while pending and added < demand and scanned < budget:
            # Publish the first item immediately. Prepare subsequent network
            # waves before taking the writer, then commit one wave at a time.
            # A rollback must leave the in-memory cursor on the same item.
            width = min(1 if first else hub.limits.connections, demand - added,
                        budget - scanned, len(pending))
            batch, items = [], []
            for item in reversed(pending[-width:]):
                if self.review_only and not review_item(index.key, item):
                    continue
                if self.prior_urls and fingerprint(item["url"]) in self.prior_urls:
                    continue
                route = item.get("origin_family", _family(index.key))
                batch.append(prepare(hub, route, provider, item, self.history))
                items.append(item)
            if batch:
                with database(hub.path, write=True) as db:
                    # A second process can approve a raise after preparation
                    # and before this batch takes the writer.
                    if hub.directory_registry and provider not in hub.directory_registry.base:
                        hub.directory_registry.sync(db, hub)
                    results = [hub.register(db, work) for work in batch]
                    if self.strategies and index.key in self.learned_roots:
                        from .directory_attribution import record
                        record(db, provider, index, self.witnesses, zip(items, results))
                added += sum(bool(r["created"]) and r["state"] == "READY" for r in results)
            del pending[-width:]
            scanned += width
            if first and added:
                self._refilling[provider] = demand - added
                break
        if not first and self._refilling.get(provider):
            self._refilling[provider] = max(0, self._refilling[provider] - added)
        return added

    def _journal(self, index, body):
        """Only a checked archive can introduce an issue and its article viewer."""
        step, parent = self.journal_pages[index.key]
        require(index.url == parent["url"], "changed journal URL")
        children, links = [], []
        if step == "archive":
            issues, more = crln_archive.parse_archive(index.url, body)
            children.extend(("issue", row) for row in issues)
            if more:
                children.append(("archive", {"url": more}))
        elif step == "issue":
            children.extend(("view", row) for row in crln_archive.parse_issue(parent, body))
        else:
            links.append(crln_archive.parse_view(parent, body))
        if children or links:
            self.page_sizes["crln"] = 1  # one selected viewer resolves to one original
        fresh = {}
        for kind, row in children:
            key = "crln-" + fingerprint(row["url"])
            prior = self.journal_pages.get(key) or fresh.get(key)
            require(not prior or prior == (kind, row), "conflicting journal witnesses")
            if not prior:
                fresh[key] = kind, row
        if not hasattr(self.hub, "_learned_indexes"):
            self.hub._learned_indexes = {}
        self.hub._learned_indexes.update({key: row["url"] for key, (_, row) in fresh.items()})
        self.journal_pages.update(fresh)
        return links, list(fresh)

    def _guide(self, name, index, body):
        if name == "tidbits":
            children, links = tidbits_archive.parse(index.url, body)
        else:
            children, links = _ADAPTERS[name].parse(name, index.url, body)
        if name == "evolt" and self.strategies.get(index.provider) == "serial":
            # Preserve the narrower awards contract for selected reviews.
            # Other dated columns can supply references on explicit opt-in.
            from . import serial_calendar
            native = {item["url"] for item in links}
            links.extend(dict(row, origin_family="datedarchive", rank=1)
                         for row in serial_calendar.candidates(index.url, body) if row["url"] not in native)
        require(children or links, "index contains no recognized entries")
        fresh = {}
        for url in children:
            require(urlsplit(url).hostname == urlsplit(_GUIDES[name]).hostname, "cross-site guide index")
            key = name if url == _GUIDES[name] else name + "-" + fingerprint(url)
            if key not in self.indexes:
                fresh[key] = url
        if fresh:
            if not hasattr(self.hub, "_learned_indexes"):
                self.hub._learned_indexes = {}
            self.hub._learned_indexes.update(fresh)
        if links:
            self.page_sizes[name] = len(links)
        return links, list(fresh)

    def _page_room(self, key, demand, peers):
        """Subtract unqueued work and estimated arrivals from the measured deficit."""
        root = _page_group(self.learned_roots, key)
        capacity = self.page_sizes.get(root)
        if not capacity:
            return not peers
        # Only witnessed siblings of the same paginated archive overlap.
        remaining = demand - len(peers) * capacity
        if remaining <= 0 or any(_page_group(self.learned_roots, k) != root for k in peers):
            return False
        # A restored archive can leave thousands of empty calendars behind.
        # Count the staged items once, only if a reader might actually fit.
        if getattr(self, "_staged", None) is None:
            self._staged = Counter()
            self._unusable = Counter()
            problems = getattr(self, "problems", {})
            for name, items in self.pending.items():
                if items:
                    group = _page_group(self.learned_roots, name)
                    self._staged[group] += len(items)
                    if name in problems:
                        self._unusable[group] += len(items)
        return self._staged[root] - self._unusable[root] < remaining

    def _step(self, key, index, pool, *, bounded=True, first=False):
        if key in self.problems:
            return self.problems[key], 0
        if time.monotonic() < self.next_check.get(key, 0):
            return "waiting", 0
        if key not in self.pending:
            if key not in self.futures:
                # Keep the executor queue empty. Both paid snapshots and new
                # reads use its threads. A withdrawn running read still counts.
                if len(self._readers) >= self._width:
                    return "reader_wait", 0
                peers = [k for k in self.futures if self.indexes[k].provider == index.provider]
                cached = any(p.exists() for p in (index.journal, index.snapshot, index.review))
                replay = index.snapshot.is_file() and not index.journal.exists() and not index.review.exists()
                if not replay and peers and (cached or _page_group(self.learned_roots, key) not in self.page_sizes):
                    return "reading", 0
                if self.acquire and not cached:
                    if time.monotonic() < self.cooldowns.get(index.provider, 0):
                        return "cooldown", 0
                    if index.provider in self._blocked:
                        return self._blocked[index.provider], 0
                    # Sibling pages see the same advisory deficit. The
                    # authoritative claim still rechecks it inside the Hub
                    # transaction. Reuse only within this pass and shape.
                    shape = index.provider, tuple(index.formats)
                    if shape not in self._read_demand:
                        self._read_demand[shape] = self._demand(index)
                    demand, reason = self._read_demand[shape]
                    if not demand:
                        self._blocked[index.provider] = reason
                        return reason, 0
                    if not self._page_room(key, demand, peers):
                        return "prefetched", 0
                # Verified local snapshots use no network slots. Even if a file
                # disappears after the stat, this turn cannot spend a grant.
                if replay:
                    self._replaying = True
                self.futures[key] = pool.submit(index.read, acquire=self.acquire and not replay)
                self._readers.add(self.futures[key])
                self._sequence += 1
                self._turns[index.provider] = self._sequence
            if not self.futures[key].done():
                if index.snapshot.is_file():
                    self._replaying = True
                return "reading", 0
            self._readers.discard(self.futures[key])
            body = self.futures.pop(key).result()
            if not body:
                reason = getattr(index, "wait_reason", "missing_index")
                delay = 1 if reason in ("no_online_capacity", "buffered") else max(1, index.wait)
                if reason == "index_turn":
                    self.next_check[key] = time.monotonic()
                    self._blocked[index.provider] = reason
                    return reason, 0
                self.next_check[key] = time.monotonic() + delay
                if reason in ("cooldown", "original_reserved") or reason.startswith("service_backoff_"):
                    self.cooldowns[index.provider] = self.next_check[key]
                return reason, 0
            child_index = self._index_links(index, body)
            next_pages, neighbors, follow_urls = set(), [], ()
            if key == _BOTANY_KEY:
                links = candidates(key, body)
                for link in links:
                    link["origin_family"] = "botany"
            elif key in self.journal_pages:
                links, neighbors = self._journal(index, body)
            elif _family(key) in _GUIDES:
                links, neighbors = self._guide(_family(key), index, body)
            elif key.startswith("learned-") and key in self.witnesses:
                from . import curated_calendar, dated_archive, linuxfr_archive, netcontrol
                from . import pcwatch_calendar, publication_calendar, review_calendar, serial_calendar
                origin = self.learned_roots[key]
                root = self.witnesses[origin]["url"]
                # A registered publication's calendar wins over an ambiguous
                # path such as /archives/2001/ shared by many list servers.
                if index.url in serial_calendar.ROOTS:
                    links = serial_calendar.candidates(index.url, body)
                    follow_urls = serial_calendar.siblings(index.url, body)
                    require(all(url in serial_calendar.ROOTS and urlsplit(url).hostname == urlsplit(index.url).hostname
                                for url in follow_urls), "foreign calendar continuation")
                elif publication_calendar.supports(index.url):
                    links, follow_urls = publication_calendar.parse(index.url, body)
                elif pcwatch_calendar.supports(index.url):
                    links, follow_urls = pcwatch_calendar.parse(index.url, body)
                elif index.url == netcontrol.ROOT:
                    links = netcontrol.candidates(index.url, body)
                elif index.url in review_calendar.ROOTS:
                    links = review_calendar.candidates(index.url, body)
                elif curated_calendar.supports(index.url):
                    links = curated_calendar.candidates(index.url, body,
                                                        hosts=self.hub.providers[index.provider]["hosts"])
                elif root == linuxfr_archive.ROOT or resource_archives.calendar(root) or resource_archives.listinfo(root):
                    if root == linuxfr_archive.ROOT:
                        links, follow_urls = linuxfr_archive.parse_with_neighbors(index.url, body)
                    else:
                        links, follow_urls = resource_archives.learned(
                            root, index.url, body, parent=self.witnesses[key].get("parent"))
                        if index.url != root:
                            for link in links:
                                link["origin_family"] = "listarchive"
                else:
                    links = dated_archive.candidates(index.url, body)
                if links:
                    self.page_sizes[origin] = len(links)
                if follow_urls:
                    parent_sha = hashlib.sha256(body).hexdigest()
                    for follow_url in follow_urls:
                        identity = fingerprint(follow_url)
                        follow = "learned-"+identity
                        if (follow not in self.indexes and not self._excluded(follow_url)
                                and identity not in self.prior_urls):
                            self.hub._learned_indexes[follow] = follow_url
                            self.learned_roots[follow] = origin
                            self.witnesses[follow] = dict(url=follow_url, parent=index.url, index_sha256=parent_sha)
                            neighbors.append(follow)
            else:
                links = candidates(key, body, next_pages=next_pages, include_collections=self.include_collections)
            # An intermediate page may only point to an admitted catalog.
            # Its own inventory is empty. Never synthesize an original for it.
            # A calendar can be valid even when every witnessed continuation
            # was already registered or excluded by the prior-run ledger.
            require(links or neighbors or follow_urls or (child_index and _family(key) == "datedarchive")
                    or _family(key) in _GUIDES or (next_pages and key in CATALOGS)
                    or key in self.journal_pages or key in w3_news.ROOTS or key in w3_news.PAGES,
                    "index contains no recognized entries")
            for follow in [*sorted(next_pages), *neighbors]:
                if self.review_only and not review_root(follow):
                    continue
                if follow in self.indexes:
                    continue
                if key in self.learned_roots:
                    self.learned_roots[follow] = self.learned_roots[key]
                self.indexes[follow] = Index(index.control, self.root, follow, index.provider,
                                             agent=index.agent, opener=index.opener)
                if self.indexes[follow].snapshot.is_file():
                    self._replaying = True
            self.pending[key] = [r for r in reversed(links) if not self._excluded(r["url"])
                                 and (not self.prior_urls or fingerprint(r["url"]) not in self.prior_urls)]
        pending = self.pending[key]
        if not pending:
            return 0, 0
        if index.provider in self._blocked and not (self._blocked[index.provider] == "buffered"
                                                    and self._refilling.get(index.provider)):
            return len(pending), 0
        if first and index.provider in self._refilling:
            return len(pending), 0
        # Use the same lock across feeds, including those configured with
        # disjoint subsets of the collections on a shared host.
        lane = next((k for k, url in INDEXES.items() if urlsplit(url).hostname == urlsplit(index.url).hostname),
                    "origin-"+fingerprint(index.provider))
        with collector_lock(self.root/lane/"fill"):
            count = self._fill(index, pending, bounded=bounded, first=first)
        return len(pending), count

    def once(self, pool):
        """Visit each root and observed continuation once, including shared providers."""
        from concurrent.futures import FIRST_COMPLETED, wait

        if self.growth is not None:
            self._refresh()
        visited, created = {}, {}
        while True:
            before = len(self.indexes)
            result = self.tick(pool, visited=visited)
            created.update(result["created"])
            visited.update((k, v) for k, v in result["pending"].items() if v not in ("reading", "reader_wait"))
            if len(visited) == len(self.indexes):
                return dict(result, created=created)
            if len(self.indexes) > before:
                # A quick catalog just exposed children. Schedule them before
                # waiting on an unrelated slow provider.
                continue
            if self.futures or self._readers:
                wait(self._readers.union(self.futures.values()), return_when=FIRST_COMPLETED)

    def _order(self, keys):
        """Drain completed reads and give independent origins the next open slots."""
        inflight = Counter(self.indexes[k].provider for k, f in self.futures.items() if not f.done())
        staged_turns = Counter()
        from .directory_prior import read, quality
        if self.priors and time.monotonic() >= self.credit_check:
            self.credit_check = time.monotonic() + 30
            try:
                self.credits = read(Path(self.root).parent / "edition-results.json").get("providers", {})
            except (OSError, ValueError, TypeError):
                pass
        now = time.monotonic()
        if self.feedback:
            from .directory_yield import explore
            # Spend the first turn on each independent host before giving
            # a healthy archive more turns. Waiting providers accumulate age.
            new = dict.fromkeys(self.indexes[k].provider for k in keys
                                if self.indexes[k].provider not in self._turns and k not in self.problems
                                and k not in self.pending and self.indexes[k].provider not in self.standby)
            ranks = {n: i for i, n in enumerate(explore(new, self.strategies, self.feedback))}
            # A never-served origin needs a clock too. A fixed first-turn
            # bonus shrinks as its peers leave the queue. Restoring a large
            # archive can then keep a newly approved site waiting indefinitely.
            self._untried_since = {n: self._untried_since.get(n, self._sequence) for n in new}

        def order(key):
            if key in self.futures:
                return (0,)
            if key in self.problems or self.next_check.get(key, 0) > now:
                return (1,)
            provider = self.indexes[key].provider
            if key in self.pending:
                # Replaying one page of duplicates may not produce even a
                # first job. Give each peer a turn before trying its siblings.
                if not self.pending[key]:
                    return (1,)
                staged_turns[provider] += 1
                return (1, staged_turns[provider])
            inflight[provider] += 1
            if self.feedback:
                # A stream of newly enrolled services must not starve
                # established providers. Bound their initial turn bonus.
                if provider in ranks:
                    # Never reset an unserved origin's wait on each sort.
                    # Tie-break simultaneous arrivals by discovery strategy.
                    waited = self._sequence - self._untried_since[provider]
                    return (2, inflight[provider], -2 * (len(ranks) + 1 + waited), ranks[provider])
                age = self._sequence + 1 - self._turns.get(provider, 0)
                estimate = self.feedback.get(self.strategies.get(provider), {}).get("score", .5)
                actual = self.credits.get(provider, {})
                weight = quality(provider, self.priors, self.yields, actual.get("eed", 0),
                                 actual.get("checked", 0))
                return (2, inflight[provider], -age * (1 + estimate) * weight, 0)
            return (2, inflight[provider], self._turns.get(provider, 0))

        # Restore a witnessed sibling before spending the same provider's
        # next network turn. An archive can expose hundreds of new months
        # ahead of the only paid month that has work ready to publish.
        # Preserve the relative order of *other* providers, including ties.
        ordered = sorted(keys, key=order)
        paid = {self.indexes[k].provider for k in ordered if (self.indexes[k].restored or k.startswith("delorie-"))
                and k not in self.pending and k not in self.futures and k not in self.problems
                and self.next_check.get(k, 0) <= now}
        if paid:
            positions = {p: [] for p in paid}
            for n, key in enumerate(ordered):
                provider = self.indexes[key].provider
                if (provider in paid and key not in self.pending and key not in self.futures
                        and key not in self.problems and self.next_check.get(key, 0) <= now):
                    positions[provider].append(n)
            for slots in positions.values():
                # Within a calendar follow the shortest witnessed path to
                # a document before spending a turn on another whole year.
                work = sorted((ordered[i] for i in slots), key=lambda k: (
                    not self.indexes[k].restored,
                    remaining_hops(self.indexes[k]) if k.startswith("delorie-") else 1))
                for i, key in zip(slots, work):
                    ordered[i] = key
        return ordered

    def tick(self, pool, *, visited=None):
        started = time.monotonic()
        self._blocked = {}
        self._replaying = False
        self._refilling = {}
        self._read_demand = {}
        self._staged = None
        width = self.hub.limits.connections
        self._width = min(width, getattr(pool, "_max_workers", width))
        self.inventory = {}
        forecast = {}
        if self.growth is not None and visited is None:
            self._refresh()
        self._readers = {f for f in self._readers if not f.done()}
        if not self.indexes:
            forecast = dict(activated=[], independent_needed=2, viable=0, learned=0,
                            registered_services=len(self.hub.discovery["providers"]), routed_services=0,
                            stocked_services=0, funded_services=[])
            if self.profile_error:
                forecast["profile_error"] = self.profile_error
            if self.catalog_error:
                forecast["catalog_error"] = self.catalog_error
            if self.registry_error:
                forecast["registry_error"] = self.registry_error
            self._publish_review(forecast)
            return dict(state="feeding", pending={}, created={}, inventory={}, forecast=forecast)
        if self.forecasting:
            from . import directory_forecast
            if self.feedback:
                search_order = list(self.standby)
            forecast = directory_forecast.select(self)
            if self.feedback:
                forecast["search_order"] = search_order
            if self.growth is not None:
                forecast["learned"] = len(set(self.learned_roots.values()))
        if self.profile_error:
            forecast["profile_error"] = self.profile_error
        if self.catalog_error:
            forecast["catalog_error"] = self.catalog_error
        added, status = {}, dict(visited or {})
        # Rotate registered families after a successful enqueue, even when
        # the provider has only one open place.
        # Interleave the same month across years while the D-Lib
        # archives share a single budget. Other providers retain rotation.
        issues = iter(sorted((k for k in self.indexes if k in issue_catalogs.ISSUES),
                             key=lambda k: issue_catalogs.ISSUES[k][1]))
        keys = [next(issues) if k in issue_catalogs.ISSUES else k for k in self.indexes]
        # Once a calendar has produced a live article, finish its short path
        # to the original before scanning further issues on the same host.
        views = {k for k, (step, _) in self.journal_pages.items() if step == "view" and k not in self.pending}
        if views:
            keys = sorted(keys, key=lambda k: k not in views)

        def visit(key, first):
            index = self.indexes[key]
            before = len(self.pending.get(key, ()))
            try:
                status[key], count = self._step(key, index, pool, bounded=visited is None, first=first)
                if count:
                    self.productive.add(index.provider)
                    self._read_demand.pop((index.provider, tuple(index.formats)), None)
                if key in self.pending:
                    added[key] = added.get(key, 0) + count
                if count and any(k != key and other.provider == index.provider
                                 for k, other in self.indexes.items()):
                    self.indexes[key] = self.indexes.pop(key)
            except ValueError as exc:
                # A schema or custody problem needs review, not a fresh GET.
                # Keep its tail for inspection, without counting it as
                # available stock that could suppress a sibling lookup.
                if self._staged is not None and key not in self.problems:
                    self._unusable[_page_group(self.learned_roots, key)] += len(self.pending.get(key, ()))
                status[key] = self.problems[key] = "review_needed: " + str(exc)
            except (OSError, CollectorBusy, sqlite3.OperationalError) as exc:
                self.next_check[key] = time.monotonic() + 30
                status[key] = "unavailable: " + type(exc).__name__
            finally:
                # A reader may finish immediately. Duplicate skips and
                # committed waves also move the cursor before a later error.
                if self._staged is not None:
                    change = len(self.pending.get(key, ())) - before
                    if change:
                        self._staged[_page_group(self.learned_roots, key)] += change

        # Get an empty origin's first usable job into the shared queue before
        # spending a whole refill on another host. Keep single-origin throughput.
        keys = [k for k in keys if k not in status]
        providers = {self.indexes[k].provider for k in keys
                     if k not in self.problems and (k not in self.pending or self.pending[k])}
        first = len(providers - set(self.standby)) > 1
        deferred = []
        for key in self._order(keys):
            provider = self.indexes[key].provider
            if provider in self.standby:
                status[key] = "standby"
                continue
            visit(key, first)
            if provider in self._refilling and isinstance(status[key], int) and status[key]:
                deferred.append(key)
        for key in deferred:
            visit(key, False)
        for key in self.indexes.keys()-status.keys():
            status[key] = "reading"
        if self.registry_error:
            forecast["registry_error"] = self.registry_error
        self._publish_review(forecast)
        # A productive pass can also be replaying a cold page on another
        # host. Exclude idle polls, one-shot calls and the sleep between ticks.
        if visited is None and self.auto_pending and any(added.values()):
            self._pass_times.append(time.monotonic() - started)
        failures = {k: i.last_failure for k, i in self.indexes.items() if i.last_failure}
        return dict(state="feeding" if any(status.values()) else "exhausted",
                    **({"index_failures": failures} if failures else {}),
                    pending=status, created=added, inventory=self.inventory,
                    **({"replaying": True} if self._replaying else {}), **({"forecast": forecast} if forecast else {}))
