"""Check retained, undated source links against public historical capture indexes."""
from __future__ import annotations

import argparse
from collections import Counter, OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from functools import lru_cache, partial
import hashlib
from html import unescape
from html.parser import HTMLParser
from itertools import islice
import json
import math
from pathlib import Path
import re
import sqlite3
import time
from urllib.parse import urlencode, urlsplit

from .archive_derivatives import roteiro_migration
from .baseline_index import BaselineIndex
from .core import YEARS, _url_parts_host, audit_binding, bit, canonical, timestamp_year, weights
from .locking import collector_lock
from .extract import decode_body
from .online import MAX_RESPONSE, ArchiveCollector, lookup_result, replay_result, request_spec
from .source_settlement import _Heartbeat
from .source_evidence_routing import EvidenceRoutes
from . import source_capture_feed, source_capture_intent, source_probe_leads
from .sqlite_runtime import connect, initialize_schema
from .store import Store
from .year_masks import accepted_masks, baseline_masks, missing_mask, years_of


DDL = """
CREATE TABLE IF NOT EXISTS authority(id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS screens(
 job TEXT NOT NULL,digest TEXT NOT NULL,state TEXT NOT NULL,next_at REAL NOT NULL,
 report TEXT NOT NULL,PRIMARY KEY(job,digest));
CREATE INDEX IF NOT EXISTS screens_retry_at ON screens(next_at) WHERE next_at>0;
CREATE TABLE IF NOT EXISTS targets(
 year INTEGER NOT NULL,host TEXT NOT NULL,url TEXT NOT NULL,origin TEXT NOT NULL,
 step INTEGER NOT NULL DEFAULT 0,state TEXT NOT NULL DEFAULT 'queued',
 due REAL NOT NULL DEFAULT 0,failures INTEGER NOT NULL DEFAULT 0,evidence TEXT,
 PRIMARY KEY(year,host));
CREATE INDEX IF NOT EXISTS targets_due ON targets(state,due,step,year,host);
CREATE INDEX IF NOT EXISTS targets_by_host ON targets(host,year) WHERE state='queued';
CREATE INDEX IF NOT EXISTS targets_queued_pick ON targets((evidence IS NULL),due,step,year,host) WHERE state='queued';
CREATE INDEX IF NOT EXISTS targets_with_evidence ON targets(year,host) WHERE evidence IS NOT NULL;
CREATE INDEX IF NOT EXISTS targets_host_membership ON targets(host,year);
CREATE TABLE IF NOT EXISTS attempts(
 id INTEGER PRIMARY KEY,year INTEGER NOT NULL,host TEXT NOT NULL,step INTEGER NOT NULL,
 provider TEXT NOT NULL,url TEXT NOT NULL,started REAL NOT NULL,state TEXT NOT NULL,receipt TEXT);
CREATE INDEX IF NOT EXISTS attempts_target ON attempts(year,host,step,state);
CREATE INDEX IF NOT EXISTS capture_ia_attempts_day ON attempts(started) WHERE provider='ia';
CREATE TABLE IF NOT EXISTS provider_wait(provider TEXT PRIMARY KEY,until_epoch REAL NOT NULL);
CREATE TABLE IF NOT EXISTS capture_provider_outages(
 provider TEXT PRIMARY KEY,backoff_seconds INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS lookup_recoveries(
 year INTEGER NOT NULL,host TEXT NOT NULL,prior_attempt INTEGER NOT NULL,
 recovery_attempt INTEGER,disposition TEXT NOT NULL,PRIMARY KEY(year,host));
CREATE TABLE IF NOT EXISTS exact_capture_intents(
 sha TEXT PRIMARY KEY, report TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS empty_queries(
 provider TEXT NOT NULL,host TEXT NOT NULL,year INTEGER NOT NULL,same_host INTEGER NOT NULL,
 url TEXT NOT NULL,observed REAL NOT NULL,expires REAL NOT NULL,
 PRIMARY KEY(provider,host,year,same_host));
CREATE TABLE IF NOT EXISTS target_origins(
 year INTEGER NOT NULL,host TEXT NOT NULL,origin_sha TEXT NOT NULL,origin TEXT NOT NULL,
 PRIMARY KEY(year,host,origin_sha)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS local_index(
 host TEXT NOT NULL,year INTEGER NOT NULL,timestamp TEXT NOT NULL,original_url TEXT NOT NULL,
 status TEXT NOT NULL,mime TEXT NOT NULL,digest TEXT,filename TEXT,provider TEXT NOT NULL,
 response_ref TEXT NOT NULL,attempt INTEGER NOT NULL,witness TEXT NOT NULL,
 PRIMARY KEY(host,year,timestamp,original_url)) WITHOUT ROWID;
CREATE TEMP TABLE IF NOT EXISTS candidates(
 host TEXT PRIMARY KEY,year_mask INTEGER NOT NULL,duplicate INTEGER NOT NULL) WITHOUT ROWID;
CREATE TEMP TABLE IF NOT EXISTS screen_origins(
 host TEXT NOT NULL,year_mask INTEGER NOT NULL,url TEXT NOT NULL,origin_sha BLOB NOT NULL,origin TEXT NOT NULL);
CREATE TEMP TABLE IF NOT EXISTS screen_survivors(host TEXT PRIMARY KEY,year_mask INTEGER NOT NULL) WITHOUT ROWID;
"""
# Keep the partial index and the selected-mode predicate identical. An
# OR with a bound mode flag hides this constraint from SQLite's planner.
_SELECTED = f"(evidence IS NOT NULL OR json_extract(origin,'$.kind')='{source_capture_intent.ORIGIN_KIND}')"
DDL += f"""
CREATE INDEX IF NOT EXISTS targets_selected_pick ON targets((evidence IS NULL),due,step,year,host)
 WHERE state='queued' AND {_SELECTED};
"""


def _next_target(db, now, mode):
    index = "INDEXED BY targets_selected_pick" if mode == "selected" else ""
    condition = "AND " + _SELECTED if mode == "selected" else ""
    return db.execute(f"""SELECT year,host,url,origin,step,failures,evidence,due,NULL FROM targets {index}
        WHERE state='queued' AND due<=? AND NOT EXISTS (SELECT 1 FROM provider_wait w
            WHERE w.until_epoch>? AND w.provider=CASE WHEN evidence IS NOT NULL THEN json_extract(evidence,'$.provider')
              WHEN step=1 THEN 'arquivo' ELSE 'ia' END)
        {condition}
        ORDER BY evidence IS NULL,due,step,year,host LIMIT 1""", (now, now)).fetchone()


ORIGIN_TOTAL_DDL = """
CREATE TABLE capture_origin_total(singleton INTEGER PRIMARY KEY CHECK(singleton=1), origins INTEGER NOT NULL);
INSERT INTO capture_origin_total SELECT 1,count(*) FROM target_origins;
CREATE TRIGGER capture_origin_total_insert AFTER INSERT ON target_origins BEGIN
 UPDATE capture_origin_total SET origins=origins+1 WHERE singleton=1;
END;
CREATE TRIGGER capture_origin_total_delete AFTER DELETE ON target_origins BEGIN
 UPDATE capture_origin_total SET origins=origins-1 WHERE singleton=1;
END;
"""
MASKED_ORIGIN_DDL = """
CREATE TABLE IF NOT EXISTS target_origin_masks(
 host TEXT NOT NULL,origin_sha BLOB NOT NULL,year_mask INTEGER NOT NULL CHECK(year_mask BETWEEN 1 AND 63),
 origin TEXT NOT NULL,PRIMARY KEY(host,origin_sha)) WITHOUT ROWID;
CREATE TABLE capture_masked_origin_total(singleton INTEGER PRIMARY KEY CHECK(singleton=1), origins INTEGER NOT NULL);
INSERT INTO capture_masked_origin_total SELECT 1,count(*) FROM target_origin_masks;
CREATE TRIGGER capture_masked_origin_insert AFTER INSERT ON target_origin_masks BEGIN
 UPDATE capture_masked_origin_total SET origins=origins+1 WHERE singleton=1;
END;
CREATE TRIGGER capture_masked_origin_delete AFTER DELETE ON target_origin_masks BEGIN
 UPDATE capture_masked_origin_total SET origins=origins-1 WHERE singleton=1;
END;
"""
_COUNT_REQUESTS = "CASE WHEN {p}state NOT IN ('started','provider_cooldown') " \
                  "THEN coalesce(json_extract({p}receipt,'$.requests'),1) ELSE 0 END"
_OLD_REQUESTS, _NEW_REQUESTS = (_COUNT_REQUESTS.format(p=p) for p in ("old.", "new."))
REQUEST_TOTAL_DDL = f"""
CREATE TABLE capture_request_total(singleton INTEGER PRIMARY KEY CHECK(singleton=1),requests INTEGER NOT NULL);
INSERT INTO capture_request_total SELECT 1,coalesce(sum({_COUNT_REQUESTS.format(p='')}),0) FROM attempts;
CREATE TRIGGER capture_request_total_insert AFTER INSERT ON attempts WHEN ({_NEW_REQUESTS})<>0 BEGIN
 UPDATE capture_request_total SET requests=requests+({_NEW_REQUESTS}) WHERE singleton=1;
END;
CREATE TRIGGER capture_request_total_update AFTER UPDATE OF state,receipt ON attempts
WHEN ({_NEW_REQUESTS})<>({_OLD_REQUESTS}) BEGIN
 UPDATE capture_request_total SET requests=requests+({_NEW_REQUESTS})-({_OLD_REQUESTS}) WHERE singleton=1;
END;
CREATE TRIGGER capture_request_total_delete AFTER DELETE ON attempts WHEN ({_OLD_REQUESTS})<>0 BEGIN
 UPDATE capture_request_total SET requests=requests-({_OLD_REQUESTS}) WHERE singleton=1;
END;
"""
LOOKUPS = (("ia", False), ("arquivo", False), ("ia", True))
RETRY_CAP = 3
RECOVERY_DELAY = 60 * 2 ** RETRY_CAP
IA_OUTAGE_INITIAL_DELAY = 300
IA_OUTAGE_MAX_DELAY = 3600
_MEMBERSHIP_BATCH = 256
_SCREEN_CHECK_EVERY = 512
_URL_CACHE_SIZE = 2048
_URL_CACHE_SAMPLE = 1024
_URL_CACHE_RECHECK_ROWS = 16384
NEGATIVE_TTL = 30 * 86400
SCREEN_REVISION = "capture-review-actions-and-complete-text-rules-v6"
_ADD_CANDIDATE = """INSERT INTO candidates VALUES(?,?,?) ON CONFLICT(host)
    DO UPDATE SET year_mask=candidates.year_mask | excluded.year_mask,duplicate=1
    WHERE candidates.duplicate=0 OR (excluded.year_mask & ~candidates.year_mask)<>0"""
_STAGE_ORIGIN = "INSERT INTO screen_origins VALUES(?,?,?,?,?)"
_YEAR_FLAGS = ",".join(f"({year},{bit(year)})" for year in YEARS)
_YEAR_COUNT = "+".join(f"(({flag} & {{mask}})<>0)" for flag in map(bit, YEARS))
_FIRST_YEAR = "(year_mask & -year_mask)"
_PENDING_FIELDS = """
    coalesce(json_extract(p.overrides,'$."'||y.year||'"[0]'),p.url) AS url,
    coalesce(json_extract(p.overrides,'$."'||y.year||'"[1]'),p.origin) AS origin"""
_PENDING_UPSERT = """
 ON CONFLICT(host) DO UPDATE SET year_mask=pending_target_hosts.year_mask | excluded.year_mask,
 overrides=json_patch(coalesce(pending_target_hosts.overrides,'{}'),coalesce(excluded.overrides,(
     SELECT json_group_object(year,json_array(excluded.url,excluded.origin))
     FROM years WHERE (excluded.year_mask & flag)<>0)))"""
PENDING_TARGET_DDL = f"""
CREATE TABLE pending_target_hosts(
 host TEXT PRIMARY KEY,year_mask INTEGER NOT NULL CHECK(year_mask BETWEEN 1 AND 63),
 url TEXT,origin TEXT,overrides TEXT) WITHOUT ROWID;
CREATE INDEX pending_target_pick ON pending_target_hosts({_FIRST_YEAR},host);
CREATE TABLE pending_target_total(singleton INTEGER PRIMARY KEY CHECK(singleton=1), years INTEGER NOT NULL);
INSERT INTO pending_target_total VALUES(1,0);
CREATE TRIGGER pending_target_insert AFTER INSERT ON pending_target_hosts BEGIN
 UPDATE pending_target_total SET years=years+({_YEAR_COUNT.format(mask="new.year_mask")}) WHERE singleton=1;
END;
CREATE TRIGGER pending_target_update AFTER UPDATE OF year_mask ON pending_target_hosts BEGIN
 UPDATE pending_target_total SET years=years+({_YEAR_COUNT.format(mask="new.year_mask")})
                                          -({_YEAR_COUNT.format(mask="old.year_mask")}) WHERE singleton=1;
END;
CREATE TRIGGER pending_target_delete AFTER DELETE ON pending_target_hosts BEGIN
 UPDATE pending_target_total SET years=years-({_YEAR_COUNT.format(mask="old.year_mask")}) WHERE singleton=1;
END;
CREATE VIEW capture_target_queue AS
 WITH years(year,flag) AS (VALUES {_YEAR_FLAGS})
 SELECT year,host,url,origin,step,state,due,failures,evidence FROM targets
 UNION ALL
 SELECT y.year,p.host,{_PENDING_FIELDS},0,'queued',0,0,NULL
 FROM pending_target_hosts p JOIN years y ON (p.year_mask & y.flag)<>0;
"""
_UNSAFE_URL = re.compile(r"[\s\x00-\x1f]")


def _open_readonly(path):
    db = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    return db


def capture_origins(db, year, hostname):
    legacy = "SELECT origin FROM target_origins WHERE year=? AND host=?"
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='target_origin_masks'").fetchone():
        return db.execute(legacy + " UNION SELECT origin FROM target_origin_masks WHERE host=? AND (year_mask & ?)<>0",
                          (year, hostname, hostname, bit(year)))
    return db.execute(legacy, (year, hostname))


def _capture_url(raw_url):
    # Reject raw whitespace before urlsplit can discard control characters.
    if _UNSAFE_URL.search(raw_url):
        return None
    try:
        parts = urlsplit(raw_url)
        hostname = _url_parts_host(parts)
    except ValueError:
        return None
    return hostname, parts._replace(fragment="").geturl()


class _ScreenURLs:
    """Sample URL reuse per screen without retaining a cache across originals."""

    def __init__(self):
        self.cache = lru_cache(maxsize=_URL_CACHE_SIZE)(_capture_url)
        self.lookup = _capture_url
        self.next_sample = _SCREEN_CHECK_EVERY
        self.checked_calls = self.checked_hits = 0

    def checkpoint(self, line):
        if self.lookup is _capture_url:
            if line >= self.next_sample:
                self.lookup = self.cache
            return
        info = self.cache.cache_info()
        calls = info.hits + info.misses
        recent_calls = calls - self.checked_calls
        if recent_calls < _URL_CACHE_SAMPLE:
            return
        # Skip the extra lookup when fewer than one in eight URL parses was reused.
        if (info.hits - self.checked_hits) * 8 < recent_calls:
            self.lookup = _capture_url
            self.next_sample = line + _URL_CACHE_RECHECK_ROWS
            self.cache.cache_clear()
            self.checked_calls = self.checked_hits = 0
        else:
            self.checked_calls, self.checked_hits = calls, info.hits


def _typed_literal(record):
    extraction = record.get("extraction") or {}
    if not isinstance(extraction, dict) or extraction.get("status") != "accepted":
        return False
    if record.get("kind") == "winhelp_reference":
        return (extraction.get("channel") == "winhelp_text" and bool(record.get("winhelp_topic"))
                and record.get("reference_role") in ("reference", "directory_access"))
    if record.get("kind") == "csv_reference":
        return (bool(record.get("csv_record")) and (
            extraction.get("channel") == "csv_field_text" and record.get("reference_role") == "csv_field_reference"
            or extraction.get("channel") == "text" and record.get("reference_role") is None))
    if record.get("kind") == "text_rule_reference":
        from .parser_factory.text_rules import retained_literal
        return retained_literal(record)
    return False


def _retained_csv_link(row):
    record = row.get("record") or {}
    return (row.get("record_type") == "source_link" and record.get("kind") == "csv_reference"
            and (record.get("extraction") or {}).get("channel") == "text" and _typed_literal(record))


def _query_reference(record):
    """Separate an observed URL from a scheme supplied only for lookup."""
    extraction = record.get("extraction") or {}
    if not isinstance(extraction, dict):
        return None, None
    if extraction.get("status", "accepted") != "accepted":
        return None, None
    original = record.get("original_url")
    if isinstance(original, str):
        return original, None
    raw = record.get("raw_reference")
    if (record.get("kind") == "literal_www" or _typed_literal(record)) and isinstance(raw, str) and raw.lower().startswith("www."):
        # The original record remains untouched. A successful capture must
        # later prove its own exact hostname and year independently.
        from .source_text import query_url
        proposed = query_url(record)
        if proposed and not _UNSAFE_URL.search(proposed):
            return proposed, "http_scheme_for_literal_www_lookup"
    return None, None


def _legacy_link_query(row, url_lookup):
    """Reuse a retained text link only as an unconfirmed query hypothesis.

    Older TXT parsers kept raw_url and character position, but omitted the
    right-hand context and token completion state. Valid URL syntax cannot
    recover that missing fact. New occurrences retain their own extraction
    contract and do not enter this compatibility path.
    """
    record = row.get("record")
    if not isinstance(record, dict) or "extraction" in record:
        return None
    if (record.get("token_integrity") in ("truncated", "ambiguous", "incomplete", "pending", "rejected")
            or record.get("status") in ("truncated", "ambiguous", "incomplete", "pending", "rejected")
            or any(record.get(key) for key in ("truncated", "sample_truncated", "ambiguous", "incomplete", "pending", "partial"))
            or any(word in str(record.get("reason", "")).lower()
                   for word in ("truncat", "ambiguous", "incomplete", "limit_exceeded"))):
        return None
    locator = record.get("record_locator") or record.get("locator") or row.get("record_locator")
    position = record.get("position")
    text_position = (isinstance(position, list) and len(position) == 2 and position[0] == "character"
                     and type(position[1]) is int and position[1] >= 0)
    if not (isinstance(locator, str) and locator.strip()) and not text_position:
        return None
    raw, retained = record.get("raw_url"), record.get("url")
    if any(not isinstance(value, str) or not value or len(value) > 4096 for value in (raw, retained)):
        return None
    target = url_lookup(raw)
    if target is None or target != url_lookup(retained):
        # A relative URL, inferred host, or conflicting resolved URL is not an
        # original literal suitable for this narrow compatibility projection.
        return None
    if record.get("hostname") not in (None, target[0]):
        return None
    # Context is used only to reject known bad prefixes, never to manufacture
    # a repaired occurrence or a stronger token-completion claim.
    for field in ("context", "surrounding_context"):
        context = record.get(field)
        at = context.find(raw) if isinstance(context, str) else -1
        if at < 0:
            continue
        from .source_text import literal_rows, query_url
        start = max(0, at - 1)
        window = context[start:at + 4096 + 160]
        for candidate in literal_rows(window):
            if candidate["extraction"]["character_start"] != at - start:
                continue
            projected = query_url(candidate)
            if candidate["extraction"]["status"] != "accepted" or not projected:
                return None
            checked = url_lookup(projected)
            if checked is None or checked[0] != target[0]:
                return None
            left, right = urlsplit(checked[1]), urlsplit(target[1])
            if (left.scheme, left.port, left.path, left.query) != (right.scheme, right.port, right.path, right.query):
                return None
    return target


def _suggest(row, years, tlds, url_lookup=_capture_url, *, review_lookup=False):
    record = row["record"]
    legacy = row.get("record_type") == "source_link"
    retained_csv = _retained_csv_link(row)
    legacy_target = _legacy_link_query(row, url_lookup) if legacy and not retained_csv else None
    if legacy and not retained_csv and legacy_target is None:
        return None
    indexed_gap = review_lookup and record.get("kind") == "capture_index_hint"
    if (not legacy and (row.get("record_type") != "observation"
            or not indexed_gap and record.get("observed_year") is not None and record.get("year_evidence_for_target") is not False)):
        return None
    kind = record.get("kind")
    if legacy and not retained_csv:
        pass  # The retained schema was checked above; it is not an observation.
    elif indexed_gap:
        pass  # The validated sidecar requests corroboration of this exact year.
    elif kind == "html_reference":
        if record.get("reference_role") != "navigation" or record.get("tag") not in ("a", "area"):
            return None
    elif kind == "pdf_link":
        # Explicit PDF annotation URI actions carry a real page binding.
        if not record.get("pdf_page"):
            return None
    elif kind == "winhelp_reference":
        # Typed web-entry controls name an explicit website entry in the book.
        if record.get("reference_role") != "directory_url_control" and not _typed_literal(record):
            return None
    elif kind == "csv_reference":
        if not _typed_literal(record):
            return None
    elif kind == "text_rule_reference":
        if not _typed_literal(record) or record.get("reference_role") not in ("text_reference", "directory_entry", "website_reference",
                                                "directory_url", "directory_url_control", "navigation"):
            return None
    elif kind not in ("text_url", "literal_www"):
        return None
    member = record.get("media_member") or {}
    if legacy and not retained_csv:
        url = legacy_target
    else:
        raw_url, _ = _query_reference(record)
        if not isinstance(raw_url, str) or len(raw_url) > 4096:
            return None
        url = url_lookup(raw_url)
        if retained_csv and (url is None or any(url_lookup(record.get(key, "")) != url for key in ("url", "raw_url"))):
            return None
    if url is None:
        return None
    hostname, target = url
    if (hostname.rsplit(".", 1)[1] not in tlds
            or (not legacy or retained_csv) and (hostname != record.get("hostname")
                or not (record.get("record_locator") or record.get("locator")))):
        return None
    # A literal host remains a lookup candidate regardless of content type,
    # source member directory or repeated suffix shape. Qualification belongs
    # to the matched archive record, not to these discovery hints.
    member_year = (member.get("iso_recording_date") or {}).get("recorded_year")
    search_years = years or ((member_year,) if member_year in YEARS else YEARS)
    return search_years, hostname, target


class CaptureEvidence:
    def __init__(self, state, frontier, hub, baseline, audit, model, index, *, interval=4,
                 agent="Creeperman/0.3 (historical website evidence)", clock=time.time, collectors=None,
                 exact_intent=None, public_lookup_mode="selected", ia_daily_budget=12):
        if public_lookup_mode not in ("selected", "all"):
            raise ValueError("public_lookup_mode must be selected or all")
        if type(ia_daily_budget) is not int or ia_daily_budget < 0:
            raise ValueError("ia_daily_budget must be a nonnegative integer")
        self.state, self.frontier, self.hub = Path(state), Path(frontier), Path(hub)
        self.baseline, self.index, self.clock = Path(baseline), Path(index), clock
        self.exact_intent = Path(exact_intent) if exact_intent is not None else None
        self.public_lookup_mode, self.ia_daily_budget = public_lookup_mode, ia_daily_budget
        self.baseline_hot = OrderedDict()
        self.pending_lookup = None
        self.queue_reader = None
        self.queue_identity = None
        self.feed_misses = {}
        self.report_counts = None
        self.review_reader = None
        self.review_identity = None
        self.review_version = None
        self.reconcile_version = None
        self.binding, self.annual = audit_binding(Path(audit), Path(model))
        self.authority = self.binding["id"]
        if self.baseline.name != self.binding["baseline_id"]:
            raise ValueError("capture evidence baseline differs from the authority")
        self.tlds = {tld for tld, weight in weights(Path(model)).items() if weight > 0}
        self.state.mkdir(parents=True, exist_ok=True)
        self.store = Store(str(self.state / "store"))
        self.collectors = collectors if collectors is not None else {
            p: ArchiveCollector(self.state / (p + ".sqlite"), interval, agent, p)
            for p in ("ia", "arquivo")}
        self.db = connect(self.state / "capture-evidence.sqlite")
        try:
            self.db.execute("PRAGMA temp_store=FILE")
            self.db.executescript(DDL)
            with self.db:
                stored = self.db.execute("SELECT id FROM authority").fetchone()
                if stored and stored[0] != self.authority:
                    raise ValueError("capture evidence state belongs to another authority")
                self.db.execute("INSERT OR IGNORE INTO authority VALUES(?)", (self.authority,))
                # Normal probes retry after their reserve window. A reserved
                # recovery may already have reached the provider before a crash.
                self.db.execute("UPDATE attempts SET state='interrupted' WHERE state='started'")
                self.db.execute("""UPDATE lookup_recoveries SET disposition='interrupted_unknown'
                    WHERE disposition='reserved' AND recovery_attempt IN (
                        SELECT id FROM attempts WHERE state='interrupted')""")
            initialize_schema(self.db, "source-capture-origin-total", ORIGIN_TOTAL_DDL)
            initialize_schema(self.db, "source-capture-masked-origins", MASKED_ORIGIN_DDL)
            initialize_schema(self.db, "source-capture-pending-hosts", PENDING_TARGET_DDL)
            initialize_schema(self.db, "source-capture-request-total", REQUEST_TOTAL_DDL)
            initialize_schema(self.db, "source-replay-migration-lineage", "", migrate=self._reconcile_migration_lineage)
            self.routes = EvidenceRoutes(self.db, self.hub)
        except BaseException:
            self.db.close()
            raise

    def close(self):
        if self.queue_reader is not None:
            self.queue_reader.close()
        if self.review_reader is not None:
            self.review_reader.close()
        self.db.close()

    def _queue(self):
        path = self.hub / "queue.sqlite3"
        stat = path.stat()
        identity = (stat.st_dev, stat.st_ino)
        if self.queue_reader is None or identity != self.queue_identity:
            if self.queue_reader is not None:
                self.queue_reader.close()
                self.queue_reader = None
            queue = _open_readonly(path)
            try:
                queue.execute("ATTACH DATABASE ? AS evidence", (
                    (self.state / "capture-evidence.sqlite").resolve().as_uri() + "?mode=ro",))
                # Reuse the two hot read sets on this one reader. Pages are
                # allocated on demand and SQLite still checks WAL revisions.
                queue.execute("PRAGMA main.cache_size=-16384")
                queue.execute("PRAGMA evidence.cache_size=-16384")
            except BaseException:
                queue.close()
                raise
            self.queue_reader = queue
            self.queue_identity = identity
            self.feed_misses.clear()
        return self.queue_reader

    def _feed_row(self, kind):
        queue = self._queue()
        # Cache empty polls against both stores. Read versions before the query
        # so a commit during the poll invalidates the miss on the next tick.
        versions = (queue.execute("PRAGMA main.data_version").fetchone()[0],
                    queue.execute("PRAGMA evidence.data_version").fetchone()[0])
        now = self.clock()
        miss = self.feed_misses.get(kind)
        if miss is not None and versions == miss[0] and miss[1] <= now < miss[2]:
            return None
        indexed = source_capture_feed.available(queue)
        if kind == "parser":
            row = source_capture_feed.parser(queue, now, SCREEN_REVISION, indexed=indexed)
        else:
            row = source_capture_feed.inspection(queue, indexed=indexed)
        if row is None:
            retry = (queue.execute("SELECT min(next_at) FROM evidence.screens WHERE next_at>0 AND next_at>?",
                                   (now,)).fetchone()[0]
                     if kind == "parser" else None)
            self.feed_misses[kind] = (versions, now, math.inf if retry is None else retry)
        else:
            self.feed_misses.pop(kind, None)
        return row

    def _archive(self):
        db = _open_readonly(self.frontier)
        try:
            self._check_review_authority(db)
        except BaseException:
            db.close()
            raise
        return db

    def _check_review_authority(self, db):
        row = db.execute("""SELECT json_extract(value,'$.authority.id')
            FROM discovery_policy_meta WHERE key='binding'""").fetchone()
        if not row or row[0] != self.authority:
            raise ValueError("capture evidence requires the current reviewed ledger")

    def _review_queue(self):
        stat = self.frontier.stat()
        identity = (stat.st_dev, stat.st_ino)
        if self.review_reader is None or self.review_identity != identity:
            replacement = self._archive()
            if self.review_reader is not None:
                self.review_reader.close()
            self.review_reader, self.review_identity = replacement, identity
            self.review_version = None
            self.reconcile_version = None
        version = self.review_reader.execute("PRAGMA data_version").fetchone()[0]
        if version != self.review_version:
            self._check_review_authority(self.review_reader)
            self.review_version = version
        return self.review_reader, version

    @staticmethod
    def _reviewed(db, year, hostname):
        return db.execute("SELECT 1 FROM discovery_seen WHERE hostname=? AND year=?", (hostname, year)).fetchone()

    def _screen_exact_intent(self, reviewed):
        if self.exact_intent is None:
            return None
        try:
            intent, body = source_capture_intent.load(self.exact_intent)
            hostname, url, years = (intent[k] for k in ("exact_hostname", "original_url", "target_years"))
            if _capture_url(url) != (hostname, url) or hostname.rsplit(".", 1)[-1] not in self.tlds:
                raise ValueError("exact capture intent is outside the current URL or TLD rules")
        except (OSError, ValueError) as exc:
            return {"state": "exact_intent_invalid", "error": str(exc)}
        plan = source_capture_intent.identity(intent)
        previous = self.db.execute("SELECT report FROM exact_capture_intents WHERE sha=?", (plan,)).fetchone()
        if previous:
            return {**json.loads(previous[0]), "reused": True}
        counts = Counter()
        with BaselineIndex(self.baseline, self.annual, self.index, years=years) as baseline, self.db:
            retained = self.store.put_bytes(body)
            origin = canonical({"kind": source_capture_intent.ORIGIN_KIND, "intent_sha256": plan,
                "source_url": intent["source"]["url"], "native_source": intent["source"],
                "native_member": intent["member"], "member_ref": retained, "locator": intent["locator"],
                "exact_original_url": url, "year_basis": "operator_query_scope"}).decode()
            for year in years:
                if baseline.contains(year, hostname):
                    counts["baseline_hits"] += 1
                elif self._reviewed(reviewed, year, hostname):
                    counts["reviewed_hits"] += 1
                else:
                    inserted = self.db.execute("""INSERT OR IGNORE INTO targets(year,host,url,origin)
                        SELECT ?,?,?,? WHERE NOT EXISTS (
                            SELECT 1 FROM pending_target_hosts WHERE host=? AND (year_mask & ?)<>0)""",
                        (year, hostname, url, origin, hostname, bit(year))).rowcount
                    counts["enqueued" if inserted else "existing_target"] += 1
            report = {"state": "exact_intent_screened", "intent_sha256": plan, **counts}
            self.db.execute("INSERT INTO exact_capture_intents VALUES(?,?)", (plan, canonical(report).decode()))
        return report

    def _scan_sources(self, reviewed, stop):
        if stop():
            return None
        job = self._feed_row("parser")
        if job is None or stop():
            return None
        task, manifest = json.loads(job["task"]), json.loads(job["manifest"])
        review_manifest = json.loads(job["review_manifest"])
        result = manifest["result"]
        try:
            Store.check_ref(result)
            path = self.hub / "results" / (result["sha256"] + ".jsonl")
            return self.screen(job["id"], task, manifest, path, reviewed, stop, review_manifest=review_manifest)
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            # Invalid identifiers cannot safely name an existing parser retry.
            if not isinstance(result, dict) or not isinstance(result.get("sha256"), str) or not re.fullmatch(r"[0-9a-f]{64}", result["sha256"]):
                raise
            self.db.rollback()
            # In review-only delivery the parser may still be on a worker. A
            # settled source whose retained result was reclaimed needs a much
            # longer recovery window than an in-flight delivery.
            released = isinstance(exc, FileNotFoundError) and job["review_state"] == "settled"
            report = {"state": "parser_released" if released else
                      "parser_wait" if isinstance(exc, FileNotFoundError) else "parser_error",
                      "job": job["id"], "error": str(exc), "screen_revision": SCREEN_REVISION,
                      "review_sha256": (review_manifest.get("result") or {}).get("sha256"),
                      "review_policy_sha256": review_manifest.get("policy_sha256")}
            with self.db:
                self.db.execute("INSERT OR REPLACE INTO screens VALUES(?,?,?,?,?)",
                    (job["id"], result["sha256"], report["state"],
                     self.clock() + (86400 if released else 900), canonical(report).decode()))
            return report

    def screen(self, job, task, manifest, path, reviewed, stop, *, review_manifest=None):
        started = time.monotonic()
        result = manifest["result"]
        years = tuple(sorted({y for y in (task.get("source_semantics") or {}).get("core_years", [])
                              if type(y) is int and y in YEARS}))
        self._begin_screen()
        routing = self.routes.load(job, task, manifest, review_manifest or {})
        digest, size, suggested, seq = hashlib.sha256(), 0, 0, 0
        urls = _ScreenURLs()
        candidates, origins = {}, []
        with Path(path).open("rb") as stream:
            for seq, raw in enumerate(stream, 1):
                if seq % _SCREEN_CHECK_EVERY == 0:
                    if stop():
                        self.db.rollback()
                        return None
                    urls.checkpoint(seq)
                    self._write_screen_batch(candidates, origins)
                digest.update(raw)
                size += len(raw)
                # Canonical records start with an ASCII object key in UTF-8.
                # Keep byte encoding detection for older or noncanonical rows.
                row = json.loads(raw.decode("utf-8", "surrogatepass") if raw.startswith(b'{"') else raw)
                if (row.get("record_line") != seq or row.get("input") != manifest["input"]
                        or row.get("source_url") != task["source_url"]):
                    raise ValueError("retained parser row differs from its completed source")
                if routing["active"]:
                    self.routes.bind_parser_row(job, row)
                hint = row.get("record", {}).get("kind") == "capture_index_hint"
                hint_years, hint_route = self.routes.allowed(job, seq, row.get("record", {}).get("hostname"), YEARS) if hint else ((), None)
                candidate = _suggest(row, hint_years if hint else years, self.tlds, urls.lookup,
                    review_lookup=bool(hint_years and hint_route and hint_route["route"] == "capture_lookup"))
                if not candidate or not candidate[0]:
                    continue
                search_years, hostname, url = candidate
                legacy = row["record_type"] == "source_link"
                retained_csv = _retained_csv_link(row)
                search_years, action = self.routes.allowed(job, seq, hostname, search_years, legacy=legacy)
                if not search_years:
                    continue
                _, query_assumption = _query_reference(row["record"]) if not legacy else (
                    None, "legacy_source_link_token_integrity_unknown")
                if retained_csv:
                    query_assumption = "retained_csv_link_requires_independent_capture"
                reference = row["record"]
                origin = {"job": job, "source_url": task["source_url"], "parser_sha256": result["sha256"],
                                    "parser_record_line": seq, "parser_record_type": row["record_type"],
                                    "locator": row["record"].get("record_locator") or row["record"].get("locator") or row.get("record_locator"),
                                    "observed_url": None if legacy else row["record"].get("original_url"),
                                    "query_url": url, "query_assumption": query_assumption,
                                    "year_basis": ("source_scope_hint" if years else "member_recording_hint"
                                                   if ((row["record"].get("media_member") or {}).get("iso_recording_date") or {}).get("recorded_year") in YEARS
                                                   else "unknown_year_search_mask")}
                for field in ("source_observed_year", "source_observed_timestamp", "date_semantics"):
                    if field in reference:
                        origin[field] = reference[field]
                if legacy:
                    origin.update(reference_basis="legacy_source_link_query_hypothesis", legacy=True,
                        token_integrity="unknown", year_evidence_for_target=False, source_ref=manifest["input"],
                        retained_link={key: row["record"][key] for key in ("raw_url", "url", "position") if key in row["record"]})
                    if retained_csv:
                        origin.update(reference_basis="retained_csv_link_query_hypothesis",
                            token_integrity="accepted_retained_literal", occurrence_confirmation=False,
                            extraction=row["record"]["extraction"])
                if action is not None:
                    origin["query_route"] = action
                origin = canonical(origin).decode()
                suggested += self._collect_screen_rows(candidates, origins, search_years, hostname, url, origin)
        if digest.hexdigest() != result["sha256"] or size != result["bytes"]:
            self.db.rollback()
            raise ValueError("retained parser fingerprint or size mismatch")
        self.routes.finish_parser(job)
        self._write_screen_batch(candidates, origins)
        counts = self._enqueue_candidates(reviewed, stop)
        if counts is None:
            return None
        report = {"state": "screened", "job": job, "parser_sha256": result["sha256"],
                  "screen_revision": SCREEN_REVISION,
                  "review_sha256": routing["review_sha256"], "review_policy_sha256": routing["review_policy_sha256"],
                  "evidence_routes": routing["routes"], "sidecar_bytes_read": routing["sidecar_bytes_read"],
                  "parser_bytes": size, "parser_records": seq, "screen_active_seconds": time.monotonic() - started,
                  "reference_year_hypotheses": suggested, **counts}
        self.db.execute("INSERT OR REPLACE INTO screens VALUES(?,?,?,?,?)",
                        (job, result["sha256"], "screened", 0, canonical(report).decode()))
        self.db.commit()
        report["screen_elapsed_seconds"] = time.monotonic() - started
        return report

    @staticmethod
    def _collect_screen_rows(candidates, origins, years, hostname, url, origin):
        mask = sum(bit(year) for year in years)
        if mask:
            previous = candidates.get(hostname)
            candidates[hostname] = (mask | previous[0], 1) if previous is not None else (mask, 0)
            origins.append((hostname, mask, url, hashlib.sha256(origin.encode()).digest(), origin))
        return len(years)

    def _begin_screen(self):
        # The whole input is verified in TEMP before this transaction needs the
        # persistent ledger's writer lock.
        if not self.db.in_transaction:
            self.db.execute("BEGIN")
        self._reset_screen()

    def _reset_screen(self):
        self.db.execute("DELETE FROM candidates")
        self.db.execute("DELETE FROM screen_origins")
        self.db.execute("DELETE FROM screen_survivors")

    def _write_screen_batch(self, candidates, origins):
        self.db.executemany(_ADD_CANDIDATE, ((host, *payload) for host, payload in candidates.items()))
        self.db.executemany(_STAGE_ORIGIN, origins)
        candidates.clear()
        origins.clear()

    def _hot_baseline_masks(self, index, hosts, wanted):
        """Cache exact results for the loaded, fingerprint-bound baseline only."""
        hot = self.baseline_hot
        missing = [host for host in hosts if hot.get(host, (0, 0))[0] & wanted != wanted]
        measured = baseline_masks(index, missing) if missing else {}
        masks = {}
        for host in hosts:
            covered, positive = hot.get(host, (0, 0))
            if host in measured:
                covered |= wanted
                positive |= measured[host]
            hot[host] = (covered, positive)
            hot.move_to_end(host)
            masks[host] = positive & wanted
        while len(hot) > 65_536:
            hot.popitem(last=False)
        return masks, len(hosts) - len(missing)

    def _enqueue_candidates(self, reviewed, stop):
        """Use the same exact B/A gate for parser and inspection receipts."""
        year_mask = 0
        for mask, in self.db.execute("SELECT DISTINCT year_mask FROM candidates"):
            year_mask |= mask
        counts = Counter()
        if year_mask:
            rows = self.db.execute("SELECT host,year_mask FROM candidates ORDER BY host")
            with BaselineIndex(self.baseline, self.annual, self.index, years=years_of(year_mask)) as baseline:
                while batch := list(islice(rows, _MEMBERSHIP_BATCH)):
                    if stop():
                        self.db.rollback()
                        return None
                    hosts = [host for host, _ in batch]
                    amasks = accepted_masks(reviewed, hosts)
                    bmasks, hits = self._hot_baseline_masks(baseline, hosts, year_mask)
                    counts["baseline_hot_hosts"] += hits
                    survivor_masks = []
                    for host, mask in batch:
                        bmask = bmasks[host]
                        uncovered = mask & missing_mask(bmask, amasks[host])
                        counts["baseline_hits"] += (mask & bmask).bit_count()
                        counts["reviewed_hits"] += (mask & ~bmask & amasks[host]).bit_count()
                        counts["outside_baseline_and_reviewed"] += uncovered.bit_count()
                        counts["fully_covered_hosts"] += not uncovered
                        if uncovered:
                            survivor_masks.append((host, uncovered))
                    if survivor_masks:
                        self.db.executemany("INSERT INTO screen_survivors VALUES(?,?)", survivor_masks)
        if stop():
            self.db.rollback()
            return None
        if counts["outside_baseline_and_reviewed"]:
            # A new source review can make an existing, paused target actionable
            # again. Preserve provider attempts/steps and replace only its
            # current query origin with a fully screened surviving occurrence.
            chosen = """SELECT o.{field} FROM screen_origins o JOIN screen_survivors s USING(host)
                WHERE o.host=targets.host AND (o.year_mask & s.year_mask & (1 << (targets.year-1996)))<>0
                ORDER BY length(o.url),o.url,o.rowid LIMIT 1"""
            counts["reactivated"] = self.db.execute(f"""UPDATE targets SET
                state=CASE WHEN step>=? THEN 'lookup_incomplete' ELSE 'queued' END,due=0,
                url=({chosen.format(field='url')}),origin=({chosen.format(field='origin')})
                WHERE state='evidence_route_wait' AND evidence IS NULL
                    AND EXISTS ({chosen.format(field='host')})""", (len(LOOKUPS),)).rowcount
            before = self._pending_count()
            # First-seen ownership is per year across both queue representations.
            # Filter only the inserts here; all surviving origins are still retained.
            available = """available AS MATERIALIZED (
                SELECT s.host,s.year_mask & ~(coalesce(p.year_mask,0) | coalesce((
                    SELECT sum(1 << (t.year-1996)) FROM targets t
                    WHERE t.host=s.host AND t.year BETWEEN 1996 AND 2001),0)) AS year_mask
                FROM screen_survivors s JOIN candidates c USING(host)
                LEFT JOIN pending_target_hosts p USING(host) WHERE c.duplicate={duplicate})"""
            self.db.execute(f"""WITH years(year,flag) AS (VALUES {_YEAR_FLAGS}), {available.format(duplicate=0)}
                INSERT INTO pending_target_hosts(host,year_mask,url,origin)
                SELECT o.host,a.year_mask,o.url,o.origin FROM screen_origins o
                JOIN available a USING(host)
                WHERE a.year_mask<>0 ORDER BY o.host
                {_PENDING_UPSERT}""")
            self.db.execute(f"""WITH years(year,flag) AS (VALUES {_YEAR_FLAGS}), {available.format(duplicate=1)}, ranked AS (
                    SELECT y.year,y.flag,o.host,o.rowid AS ordinal,row_number() OVER (
                        PARTITION BY y.year,o.host ORDER BY length(o.url),o.url,o.rowid) AS priority
                    FROM screen_origins o JOIN available a USING(host)
                    JOIN years y ON (o.year_mask & a.year_mask & y.flag)<>0
                ) INSERT INTO pending_target_hosts(host,year_mask,url,origin,overrides)
                  SELECT r.host,sum(r.flag),
                         CASE WHEN min(r.ordinal)=max(r.ordinal) THEN min(o.url) END,
                         CASE WHEN min(r.ordinal)=max(r.ordinal) THEN min(o.origin) END,
                         CASE WHEN min(r.ordinal)<>max(r.ordinal) THEN json_group_object(r.year,json_array(o.url,o.origin)) END
                  FROM ranked r JOIN screen_origins o ON o.rowid=r.ordinal WHERE r.priority=1
                  GROUP BY r.host ORDER BY r.host {_PENDING_UPSERT}""")
            counts["enqueued"] = self._pending_count() - before
            # Each locator is retained once, with only the years that still need proof.
            counts["masked_origin_rows_written"] = self.db.execute("""INSERT INTO target_origin_masks
                SELECT o.host,o.origin_sha,(o.year_mask & s.year_mask),o.origin
                FROM screen_origins o JOIN screen_survivors s USING(host) WHERE (o.year_mask & s.year_mask)<>0
                ORDER BY o.host,o.origin_sha
                ON CONFLICT(host,origin_sha) DO UPDATE SET year_mask=target_origin_masks.year_mask | excluded.year_mask
                WHERE (excluded.year_mask & ~target_origin_masks.year_mask)<>0""").rowcount
        self._reset_screen()
        return counts

    def _pending_count(self):
        return self.db.execute("SELECT years FROM pending_target_total WHERE singleton=1").fetchone()[0]

    def _next_pending(self, now):
        if now < 0 or self.db.execute(
                "SELECT 1 FROM provider_wait WHERE provider='ia' AND until_epoch>?", (now,)).fetchone():
            return None
        return self.db.execute(f"""WITH years(year,flag) AS (VALUES {_YEAR_FLAGS}), first AS (
              SELECT * FROM pending_target_hosts ORDER BY {_FIRST_YEAR},host LIMIT 1)
            SELECT y.year,p.host,{_PENDING_FIELDS},0,0,NULL,0,NULL
            FROM first p JOIN years y ON y.flag=(p.year_mask & -p.year_mask)""").fetchone()

    def _materialize_pending(self, year, host, url, origin):
        flag = bit(year)
        self.db.execute("INSERT INTO targets(year,host,url,origin) VALUES(?,?,?,?)",
                        (year, host, url, origin))
        if not self.db.execute("DELETE FROM pending_target_hosts WHERE host=? AND year_mask=?",
                               (host, flag)).rowcount:
            self.db.execute("""UPDATE pending_target_hosts SET year_mask=year_mask & ~?,
                overrides=json_remove(overrides,?) WHERE host=?""", (flag, f'$."{year}"', host))

    def _scan_inspections(self, reviewed, stop):
        """Consume committed compact lead receipts, including paused originals."""
        started = time.monotonic()
        if stop():
            return None
        row = self._feed_row("inspection")
        if row is None:
            return None
        job, digest = row["job"], row["sha"]
        task = json.loads(row["task"])
        report = {"state": "screened", "job": job, "inspection_sha256": digest,
                  "screen_revision": SCREEN_REVISION, "origin_kind": source_probe_leads.ORIGIN_KIND}
        try:
            receipt, leads = source_probe_leads.verify_receipt(row["body"], digest, row["reply"], task)
            self._begin_screen()
            suggested = 0
            candidates, origins = {}, []
            for seq, lead in enumerate(leads):
                if stop():
                    self.db.rollback()
                    return None
                if seq % _SCREEN_CHECK_EVERY == 0:
                    self._write_screen_batch(candidates, origins)
                target = _capture_url(lead["url"])
                if target is None or target[0] != lead["hostname"] or target[0].rsplit(".", 1)[-1] not in self.tlds:
                    continue
                hostname, url = target
                origin = canonical({"kind": source_probe_leads.ORIGIN_KIND, "job": job,
                    "inspection_sha256": digest, "source_url": task["source_url"],
                    "lead": lead, "year_basis": "inspection_search_mask"}).decode()
                suggested += self._collect_screen_rows(candidates, origins, years_of(lead["year_mask"]),
                                                       hostname, url, origin)
            self._write_screen_batch(candidates, origins)
            counts = self._enqueue_candidates(reviewed, stop)
            if counts is None:
                return None
            report.update(received_leads=len(leads), screen_active_seconds=time.monotonic() - started,
                          reference_year_hypotheses=suggested, **counts)
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            self.db.rollback()
            report.update(state="invalid_inspection_leads", error=str(exc)[:512])
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO screens VALUES(?,?,?,?,?)",
                            ("inspection:" + job, digest, report["state"], 0, canonical(report).decode()))
        report["screen_elapsed_seconds"] = time.monotonic() - started
        return report

    def _recovery_target(self, now):
        """Find the single missing step of an otherwise sampled target."""
        return self.db.execute("""SELECT t.year,t.host,t.url,t.origin,a.step,t.failures,
                   t.evidence,t.due,a.id AS prior_attempt
            FROM targets t JOIN attempts a ON a.year=t.year AND a.host=t.host
            WHERE t.state='lookup_incomplete' AND t.step=? AND t.evidence IS NULL
              AND json_extract(t.origin,'$.kind') IS NOT ?
              AND a.step>=0 AND a.step<?
              AND a.provider=CASE WHEN a.step=1 THEN 'arquivo' ELSE 'ia' END
              AND a.started+?<=? AND json_extract(a.receipt,'$.requests')>0
              AND (a.state='transient_failure' OR json_extract(a.receipt,'$.http_status') IN (429,503))
              AND a.id=(SELECT max(last.id) FROM attempts last WHERE last.year=t.year
                    AND last.host=t.host AND last.step=a.step AND last.state!='provider_cooldown')
              AND NOT EXISTS (SELECT 1 FROM attempts solved WHERE solved.year=t.year
                    AND solved.host=t.host AND solved.step=a.step AND solved.state='unresolved_no_match')
              AND (SELECT count(DISTINCT done.step) FROM attempts done WHERE done.year=t.year
                    AND done.host=t.host AND done.step>=0 AND done.step<?
                    AND done.state='unresolved_no_match')=?
              AND NOT EXISTS (SELECT 1 FROM provider_wait w WHERE w.provider=a.provider AND w.until_epoch>?)
              AND NOT EXISTS (SELECT 1 FROM lookup_recoveries r WHERE r.year=t.year AND r.host=t.host)
            ORDER BY a.started,t.year,t.host LIMIT 1""",
            (len(LOOKUPS), source_capture_intent.ORIGIN_KIND, len(LOOKUPS), RECOVERY_DELAY,
             now, len(LOOKUPS), len(LOOKUPS) - 1, now)).fetchone()

    def _recovery_blocker(self, reviewed, year, hostname):
        if self._reviewed(reviewed, year, hostname):
            return "already_reviewed"
        with BaselineIndex(self.baseline, self.annual, self.index, years=[year]) as baseline:
            if baseline.contains(year, hostname):
                return "baseline_match"
        return None

    def _origin_route(self, year, hostname, original, origin):
        """Recheck pending work against the current accepted review version."""
        lineage = json.loads(origin)
        if (lineage.get("kind") in (source_capture_intent.ORIGIN_KIND, source_probe_leads.ORIGIN_KIND)
                or not lineage.get("job")):
            return True, None
        job = lineage["job"]
        row = self._queue().execute("""SELECT j.task,j.manifest,r.manifest AS review_manifest
            FROM source_jobs j JOIN source_reviews r ON r.job=j.id WHERE j.id=?""", (job,)).fetchone()
        if row is None:
            return False, {"route": "source_review_wait", "job": job}
        task, parser, review = (json.loads(row[name]) for name in ("task", "manifest", "review_manifest"))
        if (lineage.get("parser_sha256") != parser["result"]["sha256"]
                or lineage.get("source_url") != task["source_url"]):
            return False, {"route": "source_version_changed", "job": job}
        if "evidence_gap_records" not in (review.get("stats") or {}):
            return True, None  # Historical schemas retain their original query contract.
        current = {"review_sha256": (review.get("result") or {}).get("sha256"),
                   "review_policy_sha256": review.get("policy_sha256"), "screen_revision": SCREEN_REVISION}
        screen = self.db.execute("SELECT state,report FROM screens WHERE job=? AND digest=?",
                                 (job, parser["result"]["sha256"])).fetchone()
        screened = json.loads(screen[1]) if screen is not None else {}
        if screen is None or screen[0] != "screened" or any(screened.get(k) != v for k, v in current.items()):
            return False, {"route": "review_screen_required", "job": job, **current}
        # The screen has checked every ordinal against the complete parser in
        # this version. Re-read/hash only the compact sidecar if its cache changed.
        self.routes.load(job, task, parser, review)
        years, route = self.routes.allowed(job, lineage["parser_record_line"], hostname, (year,),
            legacy=lineage.get("legacy") is True or lineage.get("parser_record_type") == "source_link")
        return bool(years), route

    def _actionable_origin(self, year, hostname, original, origin):
        last_route = None
        candidates = ((original, origin),)
        for source in (candidates, ((None, row[0]) for row in capture_origins(self.db, year, hostname))):
            for url, raw in source:
                if url is None:
                    if raw == origin:
                        continue
                    url = json.loads(raw).get("query_url")
                    if not isinstance(url, str) or _capture_url(url) != (hostname, url):
                        continue
                try:
                    allowed, route = self._origin_route(year, hostname, url, raw)
                except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
                    allowed, route = False, {"route": "review_validation_wait", "error": str(exc)}
                if not allowed and route and route.get("route") in ("review_validation_wait", "source_review_wait"):
                    # A missing/corrupt sidecar after a successful screen is a
                    # recoverable read failure, not a permanent source action.
                    # Let the existing screen retry and wake the same target
                    # after its retained bytes are repaired, even at one version.
                    lineage = json.loads(raw)
                    job, digest = lineage.get("job"), lineage.get("parser_sha256")
                    if job and digest:
                        stored = self.db.execute("SELECT report FROM screens WHERE job=? AND digest=?", (job, digest)).fetchone()
                        report = json.loads(stored[0]) if stored is not None else {}
                        report.update(state="review_route_wait", job=job, query_route=route,
                                      screen_revision=SCREEN_REVISION)
                        with self.db:
                            self.db.execute("INSERT OR REPLACE INTO screens VALUES(?,?,?,?,?)", (
                                job, digest, "review_route_wait", self.clock() + 900, canonical(report).decode()))
                if allowed:
                    return (url, raw), route
                last_route = route
        return None, last_route

    def _probe(self, reviewed, executor=None):
        if self.pending_lookup is not None:
            future, finish = self.pending_lookup
            if not future.done():
                return {"state": "lookup_in_flight", "requests": 0}
            self.pending_lookup = None
            return finish(future.result())
        now = self.clock()
        if self.db.execute("SELECT count(*) FROM provider_wait WHERE until_epoch>? AND provider IN ('ia','arquivo')",
                           (now,)).fetchone()[0] == 2:
            return None
        target = _next_target(self.db, now, self.public_lookup_mode)
        pending = self._next_pending(now) if self.public_lookup_mode == "all" else None
        if pending is not None and (target is None or (True, 0, 0, pending[0], pending[1]) <
                                   (target[6] is None, target[7], target[4], target[0], target[1])):
            target = pending
            with self.db:
                self._materialize_pending(*pending[:4])
        if target is None:
            target = self._recovery_target(now) if self.public_lookup_mode == "all" else None
            if target is None:
                return None
        year, hostname, original, origin, step, failures, evidence, previous_due, prior_attempt = target
        key = (year, hostname)
        lineage = json.loads(origin)
        exact = lineage.get("kind") == source_capture_intent.ORIGIN_KIND
        if exact and (step != 0 or evidence is not None or original != lineage.get("exact_original_url")):
            raise ValueError("exact capture intent departed from its original lookup scope")
        if prior_attempt is not None:
            blocker = self._recovery_blocker(reviewed, *key)
            if blocker is not None:
                with self.db:
                    self.db.execute("INSERT INTO lookup_recoveries VALUES(?,?,?,NULL,?)",
                                    (*key, prior_attempt, blocker))
                return {"state": blocker, "requests": 0}
        elif self._reviewed(reviewed, year, hostname):
            with self.db:
                self.db.execute("UPDATE targets SET state='already_reviewed' WHERE year=? AND host=?", key)
            return {"state": "already_reviewed", "requests": 0}
        if not exact and evidence is None:
            selected, route = self._actionable_origin(year, hostname, original, origin)
            if selected is None:
                with self.db:
                    self.db.execute("UPDATE targets SET state='evidence_route_wait' WHERE year=? AND host=?", key)
                return {"state": "evidence_route_wait", "requests": 0, "year": year,
                        "hostname": hostname, "query_route": route}
            if selected != (original, origin):
                original, origin = selected
                lineage = json.loads(origin)
                target = (year, hostname, original, origin, step, failures, evidence, previous_due, prior_attempt)
                with self.db:
                    self.db.execute("UPDATE targets SET url=?,origin=? WHERE year=? AND host=?", (original, origin, *key))
        if exact and self.db.execute("SELECT 1 FROM attempts WHERE year=? AND host=? LIMIT 1", key).fetchone():
            # A crash can occur after the provider received the request. The
            # earlier reservation is enough to make another exact sample unsafe.
            with self.db:
                self.db.execute("UPDATE targets SET state='lookup_incomplete',step=? WHERE year=? AND host=?",
                                (len(LOOKUPS), *key))
            return {"state": "exact_attempt_outcome_unknown", "requests": 0}
        if not exact and evidence is None:
            # L1: reuse a retained index candidate before another request.
            # Status/MIME remain evidence facts for the selected review profile.
            local_candidates = self.db.execute("""SELECT l.witness,l.provider,l.response_ref,l.attempt,a.url
                FROM local_index l JOIN attempts a ON a.id=l.attempt
                WHERE l.host=? AND l.year=?
                ORDER BY (l.status='200' AND l.mime='text/html') DESC,
                    (length(l.digest)=32) DESC,l.timestamp""", (hostname, year))
            for local in local_candidates:
                capture = json.loads(local["witness"])
                ref = json.loads(local["response_ref"])
                candidate_record = {"validation_status": "pending_review", "authority": self.authority,
                    "hostname": hostname, "year": year, "provider": local["provider"],
                    "original_url": capture["original"], "timestamp": capture["timestamp"],
                    "source_ref": ref, "source_sha256": ref["sha256"], "index_record": capture,
                    "query_url": local["url"],
                    "record_locator": {"kind": "local_index_match", "attempt": local["attempt"],
                                       "index_record": capture},
                    "date_semantics": "archive_capture_timestamp", "query_scope_complete": False,
                    "capture_status": capture["statuscode"], "capture_mimetype": capture["mimetype"],
                    "archive_digest": capture.get("digest"),
                    "review_evidence_type": "original_archive_record", "discovery_origin": lineage}
                _record_migration_lineage(candidate_record)
                if _verified_index_candidate(candidate_record, self.store):
                    with self.db:
                        self.db.execute("""UPDATE targets SET state='index_ready_for_review',step=?,evidence=?
                            WHERE year=? AND host=?""", (len(LOOKUPS), canonical(candidate_record).decode(), *key))
                    return {"state": "local_index_match", "requests": 0}
        record = json.loads(evidence) if evidence else None
        if record:
            if _verified_index_candidate(record, self.store):
                with self.db:
                    self.db.execute("UPDATE targets SET state='index_ready_for_review' WHERE year=? AND host=?", key)
                return {"state": "index_ready_for_review", "requests": 0}
            provider, action = record["provider"], "replay"
            request = {**record["index_record"], "hostname": hostname}
        else:
            provider, same_host = LOOKUPS[step]
            action = "lookup"
            mask = bit(year)
            if not exact:
                # One request covers every queued year of this host; witnesses
                # for the other years enter the local index for zero-cost reuse.
                siblings = self.db.execute("""SELECT year,origin FROM capture_target_queue WHERE host=?
                    AND state='queued' AND evidence IS NULL AND (? OR url=?)""",
                    (hostname, same_host, original)).fetchall()
                for queued_year, queued_origin in siblings:
                    if json.loads(queued_origin).get("kind") != source_capture_intent.ORIGIN_KIND:
                        selected, _ = self._actionable_origin(queued_year, hostname, original, queued_origin)
                        if selected is not None and (same_host or selected[0] == original):
                            mask |= bit(queued_year)
            request = {"hostname": hostname, "original_url": original, "target_mask": mask, "same_host": same_host}
        endpoint, params = request_spec(provider, action, request)
        if action == "lookup":
            params["limit"] = 4 if exact else 8
        url = endpoint + ("?" + urlencode(params, doseq=True) if params else "")
        cached = None
        cacheable = action == "lookup" and not exact and prior_attempt is None
        if cacheable:
            # Cache empty responses only for this bounded query identity.
            cached = self.db.execute("""SELECT observed FROM empty_queries WHERE provider=? AND host=?
                AND year=? AND same_host=? AND url=? AND expires>?""",
                (provider, hostname, year, int(bool(request.get("same_host"))), url, now)).fetchone()
        if cached is None:
            if provider == "ia":
                utc_day = int(now) // 86400 * 86400
                used = self.db.execute("SELECT count(*) FROM attempts WHERE provider='ia' AND started>=?",
                                       (utc_day,)).fetchone()[0]
                if used >= self.ia_daily_budget:
                    return {"state": "ia_daily_budget_wait", "requests": 0,
                            "next_at": utc_day + 86400}
            from .source_dispatch import admit
            candidate = hashlib.sha256(canonical([self.authority, year, hostname, step, failures,
                                                  previous_due, prior_attempt])).hexdigest()
            if not admit(self.frontier, "recover_and_corroborate", "lookup:" + candidate):
                return {"state": "shared_dispatch_wait", "requests": 0}
        with self.db:
            reservation = self.db.execute("INSERT INTO attempts(year,host,step,provider,url,started,state) VALUES(?,?,?,?,?,?,'started')",
                                          (*key, step, provider, url, self.clock())).lastrowid
            if prior_attempt is None:
                self.db.execute("UPDATE targets SET due=? WHERE year=? AND host=?", (self.clock() + 120, *key))
            else:
                self.db.execute("INSERT INTO lookup_recoveries VALUES(?,?,?,?,'reserved')",
                                (*key, prior_attempt, reservation))
        finish = partial(self._finish_probe, target, request, provider, action, url, reservation, cached)
        if cached is not None:
            return finish(None)
        fetch = self.collectors[provider].fetch
        if executor is None:
            return finish(fetch(endpoint, params))
        self.pending_lookup = executor.submit(fetch, endpoint, params), finish
        return {"state": "lookup_in_flight", "requests": 0}

    def _finish_probe(self, target, request, provider, action, url, reservation, cached, response):
        year, hostname, original, origin, step, failures, evidence, previous_due, prior_attempt = target
        key = year, hostname
        lineage = json.loads(origin)
        exact = lineage.get("kind") == source_capture_intent.ORIGIN_KIND
        record = json.loads(evidence) if evidence else None
        cacheable = action == "lookup" and not exact and prior_attempt is None
        if cached is not None:
            meta = {"requests": 0, "state": "received", "negative_cache_observed": cached[0]}
            ref = None
            received = {**meta, "state": "unresolved_no_match", "negative_cache": True,
                        "hostname": hostname, "target_mask": bit(year), "witness_mask": 0,
                        "potential_witnesses": [], "query_scope_complete": False,
                        "qualification": "not_evaluated"}
        else:
            meta, body = response
            if meta.get("state") == "provider_cooldown" and meta.get("requests") == 0:
                # The transport declined this request. Apply its provider-wide
                # deadline without consuming an attempt or moving the target.
                now, retry_at = self.clock(), meta.get("retry_at")
                if type(retry_at) not in (int, float) or not math.isfinite(retry_at) or retry_at <= now:
                    retry_at = now + 60
                with self.db:
                    self.db.execute("""INSERT INTO provider_wait VALUES(?,?) ON CONFLICT(provider)
                        DO UPDATE SET until_epoch=max(until_epoch,excluded.until_epoch)""", (provider, retry_at))
                    self.db.execute("DELETE FROM attempts WHERE id=? AND state='started'", (reservation,))
                    if prior_attempt is None:
                        self.db.execute("UPDATE targets SET due=? WHERE year=? AND host=?", (previous_due, *key))
                    else:
                        self.db.execute("DELETE FROM lookup_recoveries WHERE year=? AND host=?", key)
                return {"state": "provider_cooldown", "requests": 0}
            ref = self.store.put_bytes(body) if body is not None else None
            received = lookup_result(provider, request, body, meta) if action == "lookup" else replay_result(provider, request, body, meta)
        if exact and received["state"] == "potential_witness":
            matches = [row for row in received["potential_witnesses"] if row["original"] == original]
            received = {**received, "potential_witnesses": matches,
                "witness_mask": bit(year) if matches else 0,
                "state": "potential_witness" if matches else "exact_path_mismatch"}
        indexed = []
        if action == "lookup" and not exact and ref is not None and received.get("potential_witnesses"):
            for witness in received["potential_witnesses"]:
                try:
                    indexed.append((timestamp_year(witness["timestamp"]), witness))
                except (ValueError, KeyError, TypeError):
                    continue
            mine = [w for wy, w in indexed if wy == year]
            # The attempt receipt keeps every witnessed year so a later local
            # match for a sibling year can still bind its exact index record.
            received = {**received, "target_year_witnesses": mine,
                        "witness_mask": bit(year) if mine else 0,
                        "state": "potential_witness" if mine else "unresolved_no_match"}
        outcome = received["state"]
        state, due, next_step, failures = "queued", self.clock(), step, failures + int(bool(meta.get("requests")))
        if outcome == "potential_witness":
            witnesses = received.get("target_year_witnesses") or received["potential_witnesses"]
            capture = min(witnesses, key=lambda row: _index_witness_rank(provider, row))
            record = {"validation_status": "pending_review", "authority": self.authority, "hostname": hostname,
                "year": year, "provider": provider, "original_url": capture["original"], "timestamp": capture["timestamp"],
                "source_ref": ref, "source_sha256": ref["sha256"], "index_record": capture, "query_url": url,
                "record_locator": {"kind": "exact_host_cdx_response", "attempt": reservation, "index_record": capture},
                "date_semantics": "archive_capture_timestamp", "query_scope_complete": False,
                "capture_status": capture["statuscode"], "capture_mimetype": capture["mimetype"],
                "archive_digest": capture.get("digest"),
                "review_evidence_type": "original_archive_record", "discovery_origin": lineage}
            _record_migration_lineage(record)
            if exact:
                state = "exact_intent_review" if _verified_index_candidate(record, self.store) else "exact_intent_index_only"
            elif _verified_index_candidate(record, self.store):
                state = "index_ready_for_review"
            next_step, failures = len(LOOKUPS), 0
        elif exact:
            # Retain the result of this one physical lookup, even when the
            # provider response was incomplete or returned a different path.
            state = "sample_finished" if outcome == "unresolved_no_match" else "lookup_incomplete"
            next_step, failures = len(LOOKUPS), 0
        elif prior_attempt is not None:
            # The only missing step can become sampled; a second failure
            # leaves the original incomplete target and its retry history.
            state = "sample_finished" if outcome == "unresolved_no_match" else "lookup_incomplete"
            due, next_step, failures = previous_due, len(LOOKUPS), target[5]
        elif outcome == "replay_review":
            record.update(replay=received, replay_ref=ref)
            migrated = _record_migration_lineage(record)
            # Content diagnostics, including future quality_flags, do not
            # impose additional host-year eligibility requirements.
            state = "migration_date_review" if migrated else "ready_for_review"
        elif record and (received.get("http_status") not in (None, 429, 503) or failures >= RETRY_CAP):
            record.update(replay=received, replay_ref=ref)
            state = "index_only_review"
        elif outcome == "unresolved_no_match" or failures >= RETRY_CAP:
            next_step, failures = step + 1, 0
            if next_step == len(LOOKUPS):
                # A capped lookup does not prove a site/year never existed.
                resolved = self.db.execute("""SELECT count(DISTINCT step) FROM attempts
                    WHERE year=? AND host=? AND state='unresolved_no_match'""", key).fetchone()[0]
                state = "sample_finished" if outcome == "unresolved_no_match" and resolved == step else "lookup_incomplete"
        else:
            due += min(3600, 60 * 2 ** failures)
        with self.db:
            if provider == "ia" and meta.get("requests", 0):
                self._record_ia_outage(received.get("http_status"))
            if received.get("http_status") in (401, 403):
                self.db.execute("""INSERT INTO provider_wait VALUES(?,?) ON CONFLICT(provider)
                    DO UPDATE SET until_epoch=max(until_epoch,excluded.until_epoch)""",
                    (provider, self.clock() + 86400))
            self.db.execute("UPDATE attempts SET state=?,receipt=? WHERE id=?",
                            (outcome, canonical({**received, "response_ref": ref}).decode(), reservation))
            if indexed:
                self.db.executemany("INSERT OR IGNORE INTO local_index VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    [(hostname, wy, w["timestamp"], w["original"], str(w["statuscode"]), w["mimetype"],
                      w.get("digest"), w.get("filename"), provider, canonical(ref).decode(), reservation,
                      canonical(w).decode()) for wy, w in indexed])
            if prior_attempt is not None:
                self.db.execute("UPDATE lookup_recoveries SET disposition=? WHERE recovery_attempt=?",
                                (outcome, reservation))
            if (cacheable and cached is None and outcome == "unresolved_no_match"
                    and meta.get("http_status") == 200 and not meta.get("truncated")
                    and (len(json.loads(body)) <= 1 if provider == "ia" else not body.strip())):
                self.db.executemany("INSERT OR REPLACE INTO empty_queries VALUES(?,?,?,?,?,?,?)",
                                    [(provider, hostname, covered, int(bool(request.get("same_host"))), url,
                                      self.clock(), self.clock() + NEGATIVE_TTL)
                                     for covered in years_of(request["target_mask"])])
            self.db.execute("""UPDATE targets SET step=?,state=?,due=?,failures=?,evidence=?
                WHERE year=? AND host=?""", (next_step, state, due, failures, canonical(record).decode() if record else None, *key))
        return {"state": outcome, "requests": meta.get("requests", 0)}

    def _record_ia_outage(self, status):
        if status == 200:
            self.db.execute("DELETE FROM capture_provider_outages WHERE provider='ia'")
        elif status == 503:
            delay = self.db.execute("""INSERT INTO capture_provider_outages VALUES('ia',?)
                ON CONFLICT(provider) DO UPDATE SET backoff_seconds=min(?,2*backoff_seconds)
                RETURNING backoff_seconds""", (IA_OUTAGE_INITIAL_DELAY, IA_OUTAGE_MAX_DELAY)).fetchone()[0]
            self.db.execute("""INSERT INTO provider_wait VALUES('ia',?) ON CONFLICT(provider)
                DO UPDATE SET until_epoch=max(until_epoch,excluded.until_epoch)""",
                (self.clock() + delay,))

    def rebuild_local_index(self, *, stop=lambda: False):
        """Import verified host-year rows from retained lookup receipts in bounded pages."""
        last_attempt, checked, indexed = 0, 0, 0
        while not stop():
            page = self.db.execute("""SELECT a.id,a.host,a.provider,a.receipt FROM attempts a
                JOIN targets t ON t.year=a.year AND t.host=a.host
                WHERE a.id>? AND a.state IN ('potential_witness','unresolved_no_match')
                    AND a.receipt IS NOT NULL AND coalesce(json_extract(t.origin,'$.kind'),'')<>?
                ORDER BY a.id LIMIT 128""",
                (last_attempt, source_capture_intent.ORIGIN_KIND)).fetchall()
            if not page:
                break
            rows = []
            for attempt, hostname, provider, receipt_body in page:
                last_attempt = attempt
                checked += 1
                receipt = json.loads(receipt_body)
                ref = receipt.get("response_ref")
                if receipt.get("requests") != 1 or receipt.get("http_status") != 200 or not ref:
                    continue
                for witness in receipt.get("potential_witnesses", []):
                    try:
                        year = timestamp_year(witness["timestamp"])
                    except (ValueError, KeyError, TypeError):
                        continue
                    record = {"provider": provider, "hostname": hostname, "year": year,
                              "original_url": witness.get("original"), "timestamp": witness["timestamp"],
                              "index_record": witness, "source_ref": ref, "source_sha256": ref.get("sha256")}
                    if _verified_index_candidate(record, self.store):
                        rows.append((hostname, year, witness["timestamp"], witness["original"],
                                     str(witness["statuscode"]), witness["mimetype"], witness.get("digest"),
                                     witness.get("filename"), provider, canonical(ref).decode(), attempt,
                                     canonical(witness).decode()))
            with self.db:
                indexed += self.db.executemany(
                    "INSERT OR IGNORE INTO local_index VALUES(?,?,?,?,?,?,?,?,?,?,?,?)", rows).rowcount
        return {"attempts_checked": checked, "indexed": indexed}

    def _reconcile_settled(self, reviewed):
        """Mark review-ready targets whose key the authoritative A already holds.

        The central coordinator owns awards; this lane only reconciles its own
        target states against the current ledger, so an auto-reviewed capture
        leaves the queue without a second submission.
        """
        rows = self.db.execute("""SELECT year,host FROM targets WHERE state IN
            ('ready_for_review','index_only_review','replay_quality_review',
             'migration_date_review','exact_intent_review','replay_attribution_review')""").fetchall()
        settled = 0
        with self.db:
            for year, host in rows:
                if self._reviewed(reviewed, year, host):
                    settled += self.db.execute("UPDATE targets SET state='settled' WHERE year=? AND host=?",
                                               (year, host)).rowcount
        return settled

    @staticmethod
    def _reconcile_migration_lineage(db):
        """Correct legacy replay states while preserving their evidence bytes."""
        rows = db.execute("SELECT year,host,evidence FROM targets WHERE state='ready_for_review' "
                          "AND evidence IS NOT NULL").fetchall()
        for year, host, raw in rows:
            if _record_migration_lineage(json.loads(raw)):
                db.execute("UPDATE targets SET state='migration_date_review' WHERE year=? AND host=?", (year, host))

    def tick(self, *, stop=lambda: False, executor=None):
        reviewed, reviewed_version = self._review_queue()
        intent = self._screen_exact_intent(reviewed) if not stop() else None
        probe = self._probe(reviewed, executor) if not stop() else None
        # An active network queue must not starve newly submitted originals.
        screened = self._scan_sources(reviewed, stop)
        inspection_screen = self._scan_inspections(reviewed, stop)
        settled = 0
        if not stop():
            external = (reviewed_version, self.db.execute("PRAGMA data_version").fetchone()[0])
            if self.reconcile_version != (*external, self.db.total_changes):
                settled = self._reconcile_settled(reviewed)
                self.reconcile_version = (*external, self.db.total_changes)
        counts = self._report_counts()
        return {"screen": screened, "inspection_screen": inspection_screen, "probe": probe,
                "exact_intent": intent, "settled_reconciled": settled,
                "public_lookup_mode": self.public_lookup_mode, "ia_daily_budget": self.ia_daily_budget,
                **counts, "screens": counts["screens"].copy(), "targets": counts["targets"].copy(),
                "provider_wait_until": dict(self.db.execute("SELECT * FROM provider_wait WHERE until_epoch>?", (self.clock(),)))}

    def _report_counts(self):
        version = (self.db.total_changes, self.db.execute("PRAGMA data_version").fetchone()[0])
        now = self.clock()
        cacheable = not self.db.in_transaction
        if cacheable and self.report_counts is not None:
            seen_version, measured_at, expires_at, counts = self.report_counts
            if version == seen_version and measured_at <= now < expires_at:
                return counts
        negatives, expiry = self.db.execute("SELECT count(*),min(expires) FROM empty_queries WHERE expires>?",
                                            (now,)).fetchone()
        targets = dict(self.db.execute("SELECT state,count(*) FROM targets GROUP BY state"))
        pending = self._pending_count()
        if pending:
            targets["queued"] = targets.get("queued", 0) + pending
        counts = {"screens": dict(self.db.execute("SELECT state,count(*) FROM screens GROUP BY state")),
                "targets": targets,
                "local_index_rows": self.db.execute("SELECT count(*) FROM local_index").fetchone()[0],
                "target_origins": self.db.execute("SELECT origins FROM capture_origin_total WHERE singleton=1").fetchone()[0],
                "masked_target_origins": self.db.execute("SELECT origins FROM capture_masked_origin_total WHERE singleton=1").fetchone()[0],
                "network_requests": self.db.execute("SELECT requests FROM capture_request_total WHERE singleton=1").fetchone()[0],
                "captures_pending_review": self.db.execute("SELECT count(*) FROM targets WHERE evidence IS NOT NULL").fetchone()[0],
                "negative_cache_entries": negatives}
        if cacheable:
            self.report_counts = (version, now, math.inf if expiry is None else expiry, counts)
        return counts

class _VisibleReplay(HTMLParser):
    def __init__(self):
        super().__init__()
        self.in_body = False
        self.hidden = []
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if tag == "body":
            self.in_body = True
        elif self.in_body and tag in {"script", "style", "template"}:
            self.hidden.append(tag)

    def handle_endtag(self, tag):
        if tag == "body":
            self.in_body = False
        elif self.hidden and self.hidden[-1] == tag:
            self.hidden.pop()

    def handle_data(self, data):
        if self.in_body and not self.hidden:
            words = " ".join(data.split())
            if words:
                self.parts.append(words)


def _record_migration_lineage(record):
    if not roteiro_migration(archive_filenames=((record.get("index_record") or {}).get("filename"),)):
        return False
    record["archive_lineage"] = "arquivo_roteiro_migration"
    record["date_semantics"] = "converted_arc_local_file_mtime"
    record["review_evidence_type"] = "migration_locator"
    return True


def _index_witness_rank(provider, witness):
    filename = witness.get("filename")
    digest = witness.get("digest")
    if roteiro_migration(archive_filenames=(filename,)):
        return 2, 0
    # Prefer candidates the existing automatic profile can process, while
    # retaining every response class in the raw receipt and local index.
    profile_rank = 0 if str(witness.get("statuscode")) == "200" and witness.get("mimetype") == "text/html" else 1
    if (isinstance(digest, str) and re.fullmatch(r"[A-Z2-7]{32}", digest)
            and (provider == "ia" or (isinstance(filename, str) and re.search(r"\.warc(?:\.gz)?$", filename, re.IGNORECASE)))):
        return profile_rank, 0
    return profile_rank, 1


def _verified_index_candidate(record, store):
    """Re-read a digest-bearing capture receipt before bypassing body replay."""
    try:
        candidate = record["index_record"]
        ref = record["source_ref"]
        if (record.get("source_sha256") != ref["sha256"]
                or record.get("original_url") != candidate["original"]
                or record.get("timestamp") != candidate["timestamp"]
                or not re.fullmatch(r"[A-Z2-7]{32}", candidate.get("digest") or "")
                or _record_migration_lineage(record)):
            return False
        if record["provider"] == "arquivo" and not re.search(
                r"\.warc(?:\.gz)?$", candidate.get("filename") or "", re.IGNORECASE):
            return False
        raw = store.get_local_bytes(ref, limit=MAX_RESPONSE)
        lookup = lookup_result(record["provider"], {"hostname": record["hostname"],
            "target_mask": bit(record["year"])}, raw, {"state": "received", "http_status": 200})
        return _retained_index_match(record["provider"], candidate, lookup["potential_witnesses"])
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return False


def _retained_index_match(provider, candidate, witnesses):
    """Recognize only the exact status projection used by old Arquivo receipts."""
    if candidate in witnesses:
        return True
    if provider == "arquivo" and candidate.get("statuscode") == "200" and candidate.get("mimetype") == "text/html":
        return any(type(row.get("statuscode")) is int and row["statuscode"] == 200
                   and {**row, "statuscode": "200"} == candidate for row in witnesses)
    return False


def _replay_disposition(record, store):
    replay = record.get("replay") or {}
    if replay.get("state") != "replay_review":
        if _verified_index_candidate(record, store):
            if (record.get("discovery_origin") or {}).get("kind") == source_capture_intent.ORIGIN_KIND:
                return "retained_exact_reference_review", None
            return "index_ready_for_review", None
        return "index_only", None
    try:
        body = store.get_local_bytes(record["replay_ref"], limit=MAX_RESPONSE)
        index = store.get_local_bytes(record["source_ref"], limit=MAX_RESPONSE)
        index_record = record["index_record"]
        request = {**index_record, "hostname": record["hostname"]}
        metadata = {key: replay[key] for key in ("headers", "http_status", "requested_url", "retrieved_at",
                    "requests", "truncated") if key in replay}
        checked = replay_result(record["provider"], request, body, {**metadata, "state": "received"})
        lookup = lookup_result(record["provider"], {"hostname": record["hostname"],
            "target_mask": bit(record["year"])}, index, {"state": "received", "http_status": 200})
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return "replay_verification_required", None
    original_status = str(metadata.get("headers", {}).get("x-archive-orig-status", "200")).strip().partition(" ")[0]
    if (checked["state"] != "replay_review" or checked.get("http_status") != 200
            or original_status != "200" or checked["year"] != record["year"]
            or checked["body_sha256"] != replay.get("body_sha256")
            or record["source_ref"]["sha256"] != record.get("source_sha256")
            or not _retained_index_match(record["provider"], index_record, lookup.get("potential_witnesses", ()))
            or index_record["original"] != record.get("original_url")
            or index_record["timestamp"] != record.get("timestamp")
            or checked.get("archive_digest_matches_received_body") is False):
        return "replay_verification_required", None
    record["replay"] = {**replay, **checked}
    # All quality_flags and text similarity are diagnostic. Explicit identity,
    # timestamp and byte conflicts are handled by the verification above.
    parser = _VisibleReplay()
    try:
        parser.feed(decode_body(body))
        parser.close()
    except (AssertionError, ValueError) as exc:
        # The replay's identity, date and bytes are already verified. Failure
        # to form this optional content signature cannot invalidate them.
        record["shared_replay_diagnostic"] = {
            "code": "visible_content_parse_failed", "error_type": type(exc).__name__}
        return "ready_for_review", None
    text = " ".join(parser.parts).casefold()
    if len(text) < 200:
        return "ready_for_review", None
    title = " ".join(unescape(checked["title_hint"]).casefold().split())
    signature = hashlib.sha256((title + "\n" + text).encode()).hexdigest()
    return "ready_for_review", (record["provider"], record["year"], signature)


def export(state, path):
    state = Path(state)
    counts, groups = Counter(), defaultdict(set)
    reviewed = []
    with closing(_open_readonly(state / "capture-evidence.sqlite")) as db:
        store = Store(str(state / "store"))
        for (raw,) in db.execute("SELECT evidence FROM targets WHERE evidence IS NOT NULL ORDER BY year,host"):
            record = json.loads(raw)
            record["candidate_sha256"] = hashlib.sha256(raw.encode()).hexdigest()
            migrated = _record_migration_lineage(record)
            disposition, group = _replay_disposition(record, store)
            reviewed.append((record, disposition, group, migrated))
            if group:
                groups[group].add(record["hostname"])
    with Path(path).open("xb") as output:
        for record, disposition, group, migrated in reviewed:
            if group and len(groups[group]) >= 3:
                record["shared_replay"] = {"visible_content_sha256": group[2], "distinct_hosts": len(groups[group])}
            if migrated and disposition == "ready_for_review":
                disposition = "migration_date_review"
            record["replay_disposition"] = disposition
            counts[disposition] += 1
            output.write(canonical(record))
    return {"pending_review": sum(counts.values()), "dispositions": dict(counts), "store": str(state / "store")}


def export_candidate_origins(state, path):
    """Emit unadjudicated source locators without claiming website years."""
    count = 0
    with closing(_open_readonly(state / "capture-evidence.sqlite")) as db, Path(path).open("xb") as output:
        for host, mask, raw in db.execute("""SELECT host,year_mask,origin FROM target_origin_masks
                UNION ALL SELECT host,(1 << (year-1996)),origin FROM target_origins"""):
            try:
                origin = json.loads(raw)
            except ValueError:
                origin = None
            if not isinstance(origin, dict):
                origin = {"legacy_raw_origin": raw}
            output.write(canonical({"hostname": host, "year": None, "verification_years": list(years_of(mask)),
                "validation_status": "pending_review", "year_evidence_for_target": False,
                "source_url": origin.get("source_url"), "discovery_origin": origin}))
            count += 1
    return {"candidate_origin_records": count}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--source-db", type=Path, required=True)
    parser.add_argument("--queue-state", type=Path, required=True)
    parser.add_argument("--heartbeat", type=Path)
    parser.add_argument("--stop-file", type=Path)
    parser.add_argument("--once", action="store_true")
    exports = parser.add_mutually_exclusive_group()
    exports.add_argument("--export", type=Path)
    exports.add_argument("--export-candidate-origins", type=Path)
    parser.add_argument("--rebuild-local-index", action="store_true")
    args = parser.parse_args(argv)
    config = json.loads(args.config.read_bytes())
    options = config.get("source_evidence") or {}
    assets = {**config, **(config.get("source_settlement") or {}), **options}
    root = args.config.resolve().parent
    state = (root / options.get("state", str((root / config["state"]).resolve() / "source-evidence"))).resolve()
    baseline = root / assets["baseline"]
    index = root / assets.get("baseline_index", str((root / config["state"]).resolve() / "baseline-index"))
    if args.export:
        print(canonical(export(state, args.export)).decode(), end="")
        return
    if args.export_candidate_origins:
        print(canonical(export_candidate_origins(state, args.export_candidate_origins)).decode(), end="")
        return
    data_kind = assets.get("data_kind", (config.get("source_review") or {}).get("data_kind", "recorded"))
    if data_kind != "recorded":
        raise ValueError("public capture evidence requires recorded source data")
    intent = options.get("exact_capture_intent")
    if intent is not None and (not isinstance(intent, str) or not intent.strip() or "://" in intent):
        raise ValueError("source_evidence.exact_capture_intent must be a local JSON path")
    state.mkdir(parents=True, exist_ok=True)
    def stopped():
        return bool(args.stop_file and args.stop_file.exists())
    with collector_lock(state / "collector"), closing(_Heartbeat(args.heartbeat)) as heartbeat, closing(CaptureEvidence(
            state, args.source_db, args.queue_state, baseline, root / assets["audit"], root / assets["model"], index,
            interval=options.get("interval", 4), agent=options.get("user_agent", "Creeperman/0.3 (historical website evidence)"),
            exact_intent=root / intent if intent is not None else None,
            public_lookup_mode=options.get("public_lookup_mode", "selected"),
            ia_daily_budget=options.get("ia_daily_budget", 12))) as lane, ThreadPoolExecutor(max_workers=1) as executor:
        if args.rebuild_local_index:
            print(canonical(lane.rebuild_local_index(stop=stopped)).decode(), end="")
            return
        last = None
        while not stopped():
            poll_delay = None
            heartbeat.update(schema="source-capture-evidence-heartbeat-v1", state="checking_evidence",
                             phase="source_capture_evidence", ready=True, work_active=True)
            try:
                report = lane.tick(stop=stopped, executor=None if args.once else executor)
                probe = report["probe"] or {}
                poll_delay = {"shared_dispatch_wait": .25, "lookup_in_flight": .5,
                              "ia_daily_budget_wait": 5}.get(probe.get("state"))
                work = bool((probe and poll_delay is None) or report["screen"] or report["inspection_screen"])
                if work:
                    last = time.time()
                heartbeat.update(state="checking_evidence" if work or lane.pending_lookup else "waiting_for_targets",
                                 work_active=bool(work or lane.pending_lookup), last_progress_at=last, report=report, error=None)
            except (sqlite3.OperationalError, OSError, ValueError) as exc:
                lane.db.rollback()
                if args.once:
                    raise
                heartbeat.update(state="waiting_for_ledger", work_active=False, error=str(exc))
                work = False
            if args.once:
                print(canonical(report).decode(), end="")
                return
            if not work and poll_delay is not None:
                time.sleep(poll_delay)
            elif not work:
                for _ in range(5):
                    if stopped():
                        break
                    time.sleep(1)
        if lane.pending_lookup is not None:
            future, finish = lane.pending_lookup
            finish(future.result())


if __name__ == "__main__":
    main()
