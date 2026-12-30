"""D112 discovery on one custodian. No legacy service, leases or network client.

The catalogue producer uses the pinned source checkout. Portable descriptors
can be checked by a Worker/consumer without importing that Linux deployment.
"""
from __future__ import annotations

import builtins
import hashlib
import re
import time
from collections import Counter
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime
from functools import lru_cache
from importlib.machinery import SourceFileLoader
from pathlib import Path
from types import ModuleType, SimpleNamespace
from urllib.parse import parse_qsl, urlencode, urlsplit

from ..locking import collector_lock
from ..source_candidates import COMMON_CRAWL
from . import (
    issue_growth, periodical_capacity, periodical_history, periodical_recovery,
    periodical_resume, periodical_windows, supply,
)
from .assets import release_root
from .common import (
    KINDS,
    MIB,
    database,
    decode,
    digest,
    fingerprint,
    identifier,
    integer,
    mkdir,
    publish,
    require,
    save,
    sync,
    uid,
    wire,
)

_RELEASE = release_root() / "scripts" / "d139" / "autosupply61"
_MANIFEST = "cae1840952c4837275bdd768284c5ff6a84feebaeb004774fc17077806f28083"
_ORIGIN = "https://archive.org/advancedsearch.php?"
_CONSTRAINT = ('year:[1996 TO 2001] AND mediatype:texts AND NOT collection:inlibrary AND NOT '
               'collection:printdisabled AND NOT access-restricted-item:true AND NOT '
               'collection:sim_microfilm AND format:"DjVuTXT" AND ')
_FIELDS = "identifier,title,date,year,collection,access-restricted-item,is_dark,format"
_LIMIT = 2 * MIB
_ITEM = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,200}")
_SERIES = re.compile(r"[a-z0-9_][a-z0-9_.-]{0,200}")


@lru_cache(maxsize=1)
def _pinned():
    """Compile precisely the published bytes. Do not load an ambient module or .pyc."""
    manifest = (_RELEASE / "SHA256SUMS").read_bytes()
    require(hashlib.sha256(manifest).hexdigest() == _MANIFEST, "D112 manifest changed")
    compiled = {}
    for line in manifest.decode("ascii").splitlines():
        checksum, name = line.split()
        path = _RELEASE / name
        source = path.read_bytes()
        require(hashlib.sha256(source).hexdigest() == checksum, "D112 pin mismatch: " + name)
        if name != "feedback61.py":
            compiled[path.stem] = compile(source, str(path), "exec", dont_inherit=True)
    return compiled


class _PinnedLoader(SourceFileLoader):
    def get_code(self, fullname):
        return _pinned()[fullname]


def generator(clock=time.time, *, cohorts=None):
    """Give each producer private D112 globals, including the old sys.path insertion."""
    modules = {"sys": SimpleNamespace(path=[])}

    def local_import(name, *args):
        return modules[name] if name in modules else builtins.__import__(name, *args)

    for name in ("recall_catalog", "recall_editions", "source61"):
        module = ModuleType(name)
        module.__file__ = str(_RELEASE / (name + ".py"))
        module.__builtins__ = dict(vars(builtins), __import__=local_import)
        _PinnedLoader(name, module.__file__).exec_module(module)
        modules[name] = module
    program = modules["source61"]
    require((program.ORIGIN, program.CONSTRAINT, program.FIELDS) == (_ORIGIN, _CONSTRAINT, _FIELDS),
            "catalogue contract mismatch")
    program.now = lambda: int(clock())
    program.pulse = lambda db: (0, [])  # No D64 share, heartbeat or old deployment path.
    if cohorts is not None:
        # These are already reconciled, per-query measurements from D140.
        # Never blend them with the old shape-filtered proxy or time estimates.
        program.REFERENCE112 = _cohorts(cohorts)
    return program


def _cohorts(cohorts):
    require(isinstance(cohorts, dict), "expected reconciled query cohorts")
    measurements = {}
    for checksum, samples in cohorts.items():
        digest(checksum)
        require(isinstance(samples, (list, tuple)) and len(samples) == 3, "expected two disjoint halves")
        for row in samples:
            require(isinstance(row, (list, tuple)) and len(row) == 5, "incomplete query cost")
            n, ok, positive, units, ms = map(integer, row)
            require(n >= ok >= positive and bool(positive) == bool(units) and (ms or not n),
                    "unresolved query measurements")
        total, early, late = samples
        require(abs(early[0] - late[0]) <= 1 and
                all(a + b == c for a, b, c in zip(early, late, total)), "inconsistent query halves")
        measurements[checksum] = tuple(tuple(row) for row in samples)
    return measurements


@lru_cache(maxsize=256)
def _query_page(link):
    """Wire validation for a D112 catalogue URL, also available in the Windows package."""
    require(isinstance(link, str) and link.startswith(_ORIGIN), "invalid D112 origin")
    pairs = parse_qsl(urlsplit(link).query, strict_parsing=True, max_num_fields=6)
    require(pairs, "missing catalogue query")
    query, page = pairs[0][1], int(dict(pairs).get("page", "1"))
    require(query.startswith(_CONSTRAINT) and len(query) <= 3200, "unexpected catalogue query")
    canonical = _ORIGIN + urlencode({"q": query, "fl[]": _FIELDS, "rows": 2500, "output": "json",
                                      "sort[]": "identifier asc", "page": integer(page, 1, 1000)})
    require(canonical == link or (page == 1 and canonical.removesuffix("&page=1") == link),
            "noncanonical catalogue query")
    return page


def _page(raw, url):
    page = _query_page(url)
    require(isinstance(raw, bytes) and 0 < len(raw) <= _LIMIT, "unexpected catalogue size")
    result = decode(raw).get("response")
    require(isinstance(result, dict), "missing catalogue response")
    docs, found = result.get("docs"), integer(result.get("numFound"))
    require(integer(result.get("start")) == (page - 1) * 2500 and isinstance(docs, list)
            and len(docs) <= 2500 and all(isinstance(row, dict) for row in docs)
            and (not docs or found >= result["start"] + len(docs)), "invalid catalogue page")
    return docs, found


def _write(path, body):
    """An interrupted publication must match bytes, including the old cursor."""
    if path.exists():
        require(not path.is_symlink() and path.is_file() and path.stat().st_size == len(body)
                and path.read_bytes() == body, "conflicting publication")
        return
    stage = path.parent / (uid() + ".part")
    try:
        with stage.open("xb") as stream:
            stream.write(body)
            sync(stream)
        publish(stage, path)
    finally:
        stage.unlink(missing_ok=True)


def _proof(raw, kind, topic, url, fetched_at):
    require(kind in KINDS and isinstance(topic, str) and 0 < len(topic) <= 512, "invalid D112 query")
    docs, found = _page(raw, url)
    return {"producer": "d112", "data_kind": kind, "topic": topic, "query_url": url,
            "query_sha256": hashlib.sha256(raw).hexdigest(), "fetched_at": integer(fetched_at),
            "count": len(docs), "found": found}


def record_page(pages, raw, *, kind, topic, url, fetched_at):
    """Store the exact response and locator. A publication date is not a website date."""
    proof = _proof(raw, kind, topic, url, fetched_at)
    base = mkdir(pages)
    _write(base / (proof["query_sha256"] + ".json"), raw)
    save(base / (fingerprint(proof) + ".receipt.json"), proof)
    return proof


def descriptor(row, proof):
    return _descriptor(row, proof, fingerprint(proof))


def _descriptor(row, proof, receipt):
    item, series, sha, index, year, stamp, alias = row
    require(sha == proof["query_sha256"], "wrong catalogue digest")
    edition = {k: proof[k] for k in ("producer", "topic", "query_url", "query_sha256", "fetched_at")}
    if "query_attempt" in proof:
        edition["query_attempt"] = identifier(proof["query_attempt"])
    edition.update(id=item, series=series, doc_index=index, year=year, date=stamp,
                   alias=alias.hex(), query_receipt=receipt)
    return {"source_id": "ia:" + item, "origin_family": "ia_periodical", "format": "periodical",
            "source_url": "https://archive.org/metadata/" + item,
            "data_kind": proof["data_kind"], "edition": edition}


def _publication_stamp(stamp, year):
    """Preserve an explicit year or month without inventing the missing day."""
    if not isinstance(stamp, str) or len(stamp) > 128 or stamp[:4] != str(year):
        return False
    if re.fullmatch(r"[0-9]{4}(?:-(?:0[1-9]|1[0-2])(?:-00)?|-00-00)?", stamp):
        return True
    if not re.match(r"[0-9]{4}-[0-9]{2}-[0-9]{2}(?:$|[Tt ])", stamp):
        return False
    try:
        return datetime.fromisoformat(stamp.replace("Z", "+00:00")).year == year
    except ValueError:
        return False


def _catalogue_rows(program, raw, link, docs, scores, stats=None):
    """One selector for discovery, original receipt verification and continuation.

    D112 expand binds the page and index, validates the item and excludes
    inaccessible works. A missing format or invalid date is local to one row.
    """
    proof = dict(url=link, sha256=program.sha(raw), count=len(docs))
    # The pinned expander builds a set from collection. Reject malformed
    # records by item identity before that step, keeping the exact signed
    # bytes, original offsets and all public-access checks intact.
    malformed = [i for i, doc in enumerate(docs)
                 if not isinstance(doc.get("collection", []), list)
                 or any(isinstance(c, (dict, list)) for c in doc.get("collection", []))]
    require(not malformed or len(malformed) < len(docs), "invalid catalogue collections")
    excluded = {docs[i]["identifier"] for i in malformed if isinstance(docs[i].get("identifier"), str)}
    if malformed and stats is not None:
        stats["malformed_collections"] = len(malformed)
    rows = []
    for item, series, meta in program.expand([(raw, proof)], excluded):
        i, stamp, year = meta["doc_index"], meta["date"], meta["year"]
        doc = docs[i]
        title = doc.get("title")
        if (not isinstance(title, str) or not title.strip() or not _SERIES.fullmatch(series)
                or not isinstance(doc.get("collection", []), list)
                or str(doc.get("access-restricted-item", False)).lower() not in ("false", "0", "none")
                or not _publication_stamp(stamp, year) or program.publication_year(stamp) != year
                or program.date_warnings(item, year, title, "")):
            continue
        alias = program.tag((series, stamp[:10], " ".join(title.casefold().split())))
        row = (item, series, proof["sha256"], i, year, stamp, alias)
        if _eligible(row, doc):
            rows.append(row)
    rows.sort(key=lambda r: (-scores.get(r[1], 0), -r[4], program.tag(r[0])))
    if stats is not None:
        stats.update(reserved=0, other_exclusions=len(docs) - len(rows))
    return rows


def _eligible(row, doc):
    # The pinned routine already checks the date, item ID and public access.
    # A malformed format string must not pass via substring membership.
    formats = doc.get("format")
    collections = {str(value).strip().casefold() for value in doc.get("collection", [])}
    return ((formats == "DjVuTXT" or isinstance(formats, list) and "DjVuTXT" in formats)
            and not collections.intersection(("inlibrary", "printdisabled", "sim_microfilm"))
            and not COMMON_CRAWL.search(row[0]) and not COMMON_CRAWL.match(doc["title"].strip())
            and not COMMON_CRAWL.search(str(doc.get("collection"))))


def _stat(path, maximum):
    import stat
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode) and info.st_size <= maximum, "invalid D112 asset")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


class _PartialStock(dict):
    """Bound unlisted counts by the smallest visible series and remaining mass.

    The gate sends the largest series first. The non-series key also keeps
    sum(stock.values()) exact for the supply planner and persisted decision.
    """
    def __init__(self, counts):
        super().__init__(counts)
        self.unknown_max = min(counts.values())

    def get(self, key, default=None):
        return super().get(key, self.unknown_max)


class ChangedWitness(ValueError):
    """A shared witness changed while preparing an as-yet uncommitted slice."""


_active_pages = ContextVar("d112_active_pages", default=None)


@contextmanager
def _verified_slice():
    """Check each distinct file generation before and after this read-only slice."""
    pages = {}
    token = _active_pages.set(pages)
    try:
        yield
    finally:
        _active_pages.reset(token)
    for (page, receipt), (previous, _) in pages.items():
        try:
            current = _stat(page, _LIMIT), _stat(receipt, 65536)
        except (OSError, ValueError) as exc:
            raise ChangedWitness("changed catalogue witness") from exc
        if current != previous:
            raise ChangedWitness("changed catalogue witness")


def _index(page, receipt):
    active = _active_pages.get()
    if active is not None and (page, receipt) in active:
        return active[page, receipt][1]
    signature = _stat(page, _LIMIT), _stat(receipt, 65536)
    rows = _verified(page, receipt, *signature)
    if active is not None:
        active[page, receipt] = (signature, rows)
    return rows


# Independent sealed feeds can interleave in one supply slice. Retain only
# offset -> verified fingerprint, never the original response or row objects.
@lru_cache(maxsize=2 * supply.WRITE_BATCH)
def _verified(page, receipt, page_stat, receipt_stat):
    """Validate a shared page once per file generation, never once per candidate."""
    raw, proof = page.read_bytes(), decode(receipt.read_bytes())
    receipt_id = fingerprint(proof)
    require(page_stat == _stat(page, _LIMIT) and receipt_stat == _stat(receipt, 65536)
            and receipt_id + ".receipt.json" == receipt.name
            and hashlib.sha256(raw).hexdigest() == proof["query_sha256"]
            and page.stem == proof["query_sha256"], "changed catalogue page or receipt")
    link = proof["query_url"]
    docs, found = _page(raw, link)
    require(found == integer(proof["found"]) and len(docs) == integer(proof["count"]),
            "catalogue count mismatch")
    rows = _catalogue_rows(generator(), raw, link, docs, {})
    return {r[3]: fingerprint(_descriptor(r, proof, receipt_id)) for r in rows}


def validate_source(source, kind, *, pages=None):
    """Verify the wire binding. At admission require the original page and query receipt too."""
    edition = source["edition"]
    item = edition["id"]
    require(kind in KINDS and source["data_kind"] == kind and source["format"] == "periodical"
            and source["origin_family"] == "ia_periodical" and edition["producer"] == "d112"
            and _ITEM.fullmatch(item) and not item.lower().endswith((".", "_images"))
            and not re.fullmatch(r"(?:con|aux|nul|prn|(?:lpt|com)[1-9])", item.split(".")[0], re.IGNORECASE)
            and not COMMON_CRAWL.search(item) and source["source_id"] == "ia:" + item
            and source["source_url"] == "https://archive.org/metadata/" + item, "wrong periodical item")
    if "query_attempt" in edition:
        identifier(edition["query_attempt"])
    require(set(edition) - {"query_attempt"} == {"id", "series", "doc_index", "year", "date", "alias", "query_receipt",
                             "producer", "topic", "query_url", "query_sha256", "fetched_at"}
            and _SERIES.fullmatch(edition["series"]) and not COMMON_CRAWL.search(edition["series"])
            and re.fullmatch("[0-9a-f]{32}", edition["alias"])
            and isinstance(edition["topic"], str) and 0 < len(edition["topic"]) <= 512,
            "invalid periodical locator")
    stamp = edition["date"]
    year = integer(edition["year"], 1996, 2001)
    require(_publication_stamp(stamp, year), "invalid edition date")
    _query_page(edition["query_url"])
    integer(edition["fetched_at"])
    index = integer(edition["doc_index"], 0, 2499)
    checksum, proof = digest(edition["query_sha256"]), digest(edition["query_receipt"])
    if pages is not None:
        page = Path(pages) / (checksum + ".json")
        receipt = Path(pages) / (proof + ".receipt.json")
        try:
            rows = _index(page, receipt)
        except OSError as exc:
            # A missing local D112 module is not an arriving witness.
            missing = isinstance(exc, FileNotFoundError) and exc.filename in (str(page), str(receipt))
            paths = (page, receipt) if missing else ()
            raise supply.WitnessPending("missing discovery witness", paths=paths) from exc
        require(rows.get(index) == fingerprint(source), "edition not bound to catalogue witness")
    return edition


_RESERVED = "EXISTS(SELECT 1 FROM reserved WHERE tag=k)"
_KNOWN = "EXISTS(SELECT 1 FROM catalogue WHERE id=k) OR EXISTS(SELECT 1 FROM legacy_items WHERE id=k)"
_ALIASES = _RESERVED + " OR EXISTS(SELECT 1 FROM catalogue WHERE alias=k)"


def _present(db, values, predicate):
    """Cluster history probes by index key. Retain SQLite NOCASE on stored IDs."""
    keys, present = sorted(values), set()
    for first in range(0, len(keys), 256):
        chunk = keys[first:first+256]
        slots = ",".join("(?)" for _ in chunk)
        sql = f"WITH q(k) AS (VALUES {slots}) SELECT k FROM q WHERE {predicate}"
        present.update(row[0] for row in db.execute(sql, chunk))
    return present


def _insert_editions(program, db, rows, number, stats):
    """Apply one authenticated page in original order under BEGIN IMMEDIATE."""
    known = _present(db, (row[0] for row in rows), _KNOWN)
    new, added = [], set()
    for row in rows:
        # Pinned D112 identifiers are ASCII and catalogue.id uses NOCASE.
        key = row[0].lower()
        if row[0] in known or key in added:
            stats["duplicates"] += 1
            continue
        new.append(row)
        added.add(key)
    # A second edition of the same title is still eligible. Count aliases
    # from the same page only after the first accepted item has appeared.
    aliases = _present(db, (row[6] for row in new), _ALIASES)
    for row in new:
        if row[6] in aliases:
            stats["alias_only"] += 1
        aliases.add(row[6])
    db.executemany(f"INSERT INTO catalogue({program.COLS},origin,search) VALUES(?,?,?,?,?,?,?,'d140',?)",
                   ((*row, number) for row in new))
    return new


def _ordered(program, db, raw, link, topic, scores, live, *, fresh_sample=True):
    """Reuse D112 publish ordering. A title alias cannot consume a different item."""
    docs, _ = _page(raw, link)
    stats = Counter(duplicates=0, guide_hits=0, alias_only=0)
    ranked = _catalogue_rows(program, raw, link, docs, scores, stats)
    rows = []
    tags = [program.tag(row[0].casefold()) for row in ranked]
    reserved = _present(db, tags, _RESERVED)
    for row, item in zip(ranked, tags):
        if item in reserved:
            stats["reserved"] += 1
        else:
            rows.append(row)

    if fresh_sample:
        # Deduct known identities before they can consume a bounded sample.
        # The insertion transaction still checks for intervening additions.
        known = _present(db, (row[0] for row in rows), _KNOWN)
        stats["duplicates"] += len(known)
        rows = [row for row in rows if row[0] not in known]
    if topic.startswith(("wide71-", "guide74-", "yield75-", "program76-", periodical_windows.PREFIX)):
        rows = program.interleave_series(rows)
    rows = program.prioritize76(program.guide_order(rows, docs), docs)
    selected = program.sample106(rows, docs, live)
    stats["deferred106"] = len(rows) - len(selected)
    stats["other_exclusions"] += stats["deferred106"]
    if topic.startswith(("returns106-", "gain112-")):
        selected = program.interleave_series(selected)
    return selected, docs, stats


def _complete_additions(program, db):
    """Prove full coverage before reusing a day under a narrower policy."""
    prefix = program.url(program.CONSTRAINT + "addeddate:[", 1).partition("&")[0]
    history = {}
    for link, state, received, found in db.execute("""SELECT url,state,received,found
            FROM searches WHERE instr(url,?)=1 ORDER BY id""", (prefix,)):
        query, page = program.parse(link)
        history.setdefault(query, {})[page] = (state, received, found)
    complete = set()
    for query, pages in history.items():
        found = pages.get(1, (None, None, None))[2]
        if found is None:
            continue
        expected = max(1, (found + 2499) // 2500)
        if len(pages) == expected and all(
                pages.get(n) == ("ok", min(2500, found - (n-1)*2500), found)
                for n in range(1, expected+1)):
            complete.add(query)
    return complete


def _growth_queries(program, db, policy):
    """Bind daily additions to the operator's registered families and years.

    Static trials already contain both filters. The frozen growth chooser
    also enumerates a broad post-snapshot query per day. Narrow those URLs
    before its history lookup, not after choosing a potentially paid page.
    """
    defaults = issue_growth.settings({"schema": issue_growth.SCHEMA, "enabled": True})
    filters = []
    years = sorted(policy["years"])
    if years != sorted(defaults["years"]):
        filters.append("year:(" + " OR ".join(map(str, years)) + ")")
    if set(policy["families"]) != set(defaults["families"]):
        # Use the exact closed title/collection clauses of the static trials.
        # Canonical order makes a reordered allowlist hit the same receipts.
        sample = dict(years=years[:1], families=sorted(policy["families"]))
        prefix = program.CONSTRAINT + f"year:{years[0]} AND "
        clauses = [q.removeprefix(prefix) for _, q in issue_growth.trials(program, policy=sample)]
        filters.append("(" + " OR ".join(clauses) + ")")
    if not filters:
        return program
    complete = _complete_additions(program, db)
    suffix = " AND " + " AND ".join(filters)
    templates = {}

    def url(query, page):
        if query.startswith(program.CONSTRAINT + "addeddate:[") and query not in complete:
            templates[query + suffix] = query
            query += suffix
        return program.url(query, page)

    def parse(link):
        # Only canonical URLs emitted for this exact scope map back to the
        # chooser's daily key. Receipts and the D112 producer keep the full URL.
        query, page = program.parse(link)
        return templates.get(query, query), page

    return SimpleNamespace(CONSTRAINT=program.CONSTRAINT, url=url, parse=parse)


def ranking(program, db, now, seed, feedback, kind, *, annual=None):
    recent = program.stored(db, "recent", {})
    ranking = program.stored(db, "ranking69", program.INITIAL69)
    if feedback is not None:
        _stat(feedback, 4*MIB)
        recent = decode(feedback.read_bytes())
        require(recent["data_kind"] == kind and isinstance(recent["data"], dict),
                "invalid discovery feedback")
        integer(recent["at"])
        if "hints" in recent:
            ranking = recent
    live = recent.get("data", {}) if 0 <= now - recent.get("at", 0) < 86400 else {}
    hints = program.valid_hints(ranking["hints"]) if 0 <= now - ranking["at"] < 86400 else []
    require(isinstance(live, dict), "invalid D112 feedback")
    if annual is not None and 0 <= now - recent.get("at", 0) < 86400:
        annual.update(recent.get("annual", {}))
    return program.ranking(seed["history"], live), live, hints


def _transient(cost):
    """No explicit provider wait, rejection or indeterminate network charge."""
    return (cost and not cost.get("unknown", True) and not cost.get("retry_after_s")
            and cost.get("requests", 0) >= 2 and cost.get("last_status") in (500, 502, 504, 507))


def retry_epoch(db, program):
    """Keep the pinned D112 cadence except for measured transient failures.

    Use one endpoint-wide exponential wait based on successful catalogue
    round trips. D112 still cools the specific failed URL separately. A
    declared provider delay or an uncertain request can never be shortened.
    """
    past = []
    for row in db.execute("SELECT at,state,elapsed,cost,topic FROM searches ORDER BY id DESC"):
        if (row[1] == "OSError" and (row[4] or "").startswith(periodical_resume.PREFIX) and row[3]
                and periodical_resume.rejected(decode(row[3]))):
            continue
        past.append(row[:4])
        if len(past) == 16:
            break
    due = program.next_search87([tuple(r[:3]) for r in past], True)
    if not past:
        return due
    at, state, elapsed, raw = past[0]
    if not raw or state == "ok":
        return due
    cost = decode(raw)
    if cost.get("retry_after_s"):
        return max(due, at + (elapsed or 0) + cost["retry_after_s"])
    if state != "OSError" or not _transient(cost):
        return due
    failures = 0
    for _, result, _, payload in past:
        if result == "ok":
            break
        if result != "OSError" or not payload or not _transient(decode(payload)):
            return due
        failures += 1
    latency = [t for _, result, t, _ in past if result == "ok" and t]
    if not latency:
        return due
    from statistics import median
    base = max(median(latency), elapsed or 0, cost.get("interval_s", 0))
    return min(due, at + (elapsed or 0) + base * 2**failures)


class InvalidResponse(ValueError):
    """A charged catalogue attempt failed validation. D112 controls the next retry."""


class Producer:
    """Consume only signed-off private inputs and one authorized response per tick.

    request(url) must enforce the provider grant, status/headers and 2 MiB
    streaming bound. Return bytes, None for no grant, or raise for an actual
    failed attempt. Optional request.receipt is recorded locally, never forwarded.
    """

    def __init__(self, state, directory, *, kind, seed, reserved, options, history=None,
                 feedback=None, cohorts=None, continuation=None, clock=time.time, query_outcomes=None,
                 recovery_interval=3):
        require(kind in KINDS and isinstance(options, dict) and "source" not in options,
                "invalid discovery producer")
        self.root, self.directory = mkdir(state), mkdir(directory)
        self.kind, self.clock, self.options = kind, clock, decode(wire(options))
        self.pages, self.path = mkdir(self.root / "pages"), self.root / "discovery.sqlite"
        self.program = generator(clock, cohorts=cohorts)
        # Keep canonical URL parsing local to this producer. Historical reads
        # used by different ranking rules frequently refer to the same pages.
        self.program.parse = lru_cache(maxsize=8192)(self.program.parse)
        self.program.url = lru_cache(maxsize=8192, typed=True)(self.program.url)
        self.recovery_interval = integer(recovery_interval, 0, 1000)
        self.measured = self.program.REFERENCE112 if cohorts is not None else {}
        self.query_outcomes = query_outcomes
        self.feedback = Path(feedback) if feedback is not None else None
        self.seed = decode(Path(seed).read_bytes())
        require(isinstance(self.seed["history"], dict) and isinstance(self.seed["query"], list),
                "missing D112 seed")
        for name, url, count in self.seed["query"]:
            require(isinstance(name, str) and 0 < len(name) <= 512, "invalid seed topic")
            _query_page(url)
            self.program.parse(url)
            integer(count)
        with collector_lock(self.path), database(self.path, schema=periodical_history.SCHEMA + periodical_resume.SCHEMA, write=True) as db:
            periodical_history.initialize(db, kind=kind, seed=self.seed, reserved=Path(reserved),
                                          history=history, program=self.program, options=self.options)
            self.continuation = periodical_resume.initialize(db, kind, continuation)
            if cohorts is not None:
                db.execute("INSERT OR IGNORE INTO measured_cohorts VALUES(?,?)",
                           (fingerprint(self.program.REFERENCE112), wire(self.program.REFERENCE112)))

    def _legacy_shelf(self, db):
        # Only unassigned D112 candidates can be transferred. A released
        # edition, attempt or old pending review never gets a new task.
        rows = db.execute(f"""SELECT {self.program.COLS} FROM catalogue WHERE projection='shelf64'
            AND id NOT IN (SELECT id FROM legacy_items) ORDER BY seq LIMIT 2501""").fetchall()
        if not rows:
            return None
        checksums = {row["query_sha256"] for row in rows}
        require(len(rows) <= 2500 and len(checksums) == 1, "invalid D112 shelf")
        checksum, = checksums
        event = db.execute("""SELECT id,at,topic,url,received,found,sha FROM searches
            WHERE state='ok' ORDER BY id DESC LIMIT 1""").fetchone()
        require(event and event["sha"] == checksum, "shelf is not the latest D112 receipt")
        path = self.pages / (checksum + ".json")
        if not path.is_file():
            return {"state": "missing_page", "query_sha256": checksum, "remaining": len(rows)}
        _stat(path, _LIMIT)
        raw = path.read_bytes()
        require(self.program.sha(raw) == checksum, "changed shelf page")
        proof = record_page(self.pages, raw, kind=self.kind, topic=event["topic"],
                            url=event["url"], fetched_at=event["at"])
        require((proof["count"], proof["found"]) == (event["received"], event["found"]),
                "shelf page count conflict")
        for row in rows:
            validate_source(descriptor(row, proof), self.kind, pages=self.pages)
        with db:
            db.executemany("UPDATE catalogue SET search=? WHERE id=?", ((event["id"], r["id"]) for r in rows))
            db.execute("UPDATE searches SET receipt=?,total=? WHERE id=?", (wire(proof), len(rows), event["id"]))

    def _stage(self, db, event, demand, *, raw=None, sealed=None):
        # A durable response owns this turn even if the process died before
        # ranking its documents. Use that turn's feedback, never today's.
        number = event["id"]
        proof = decode(event["receipt"])
        if raw is None:
            page = self.pages / (digest(event["sha"]) + ".json")
            _stat(page, _LIMIT)
            raw = page.read_bytes()
        require(self.program.sha(raw) == event["sha"] == proof["query_sha256"]
                and (event["url"], event["topic"]) == (proof["query_url"], proof["topic"]),
                "changed acquired response")
        features = decode(db.execute("SELECT features FROM decisions WHERE digest=?",
                                     (event["decision"],)).fetchone()[0])
        require(fingerprint(features) == event["decision"] and features["release"] == _MANIFEST
                and features["seed"] == fingerprint(self.seed), "changed D112 decision")
        growth = features.get("issue_growth")
        if growth is not None:
            require("continuation" not in features and issue_growth.settings(growth) == growth,
                    "changed issue growth decision")
        matches, accepted_titles = {}, Counter()
        save(self.pages / (fingerprint(proof) + ".receipt.json"), proof)
        live = features["live"]
        scores = self.program.ranking(self.seed["history"], live)
        try:
            if "continuation" in features:
                stats = periodical_resume.stage(self, db, event, features, raw, proof, scores)
            else:
                rows, docs, stats = _ordered(self.program, db, raw, event["url"], event["topic"], scores, live,
                                             fresh_sample=features.get("fresh_sample") is True)
                if growth:
                    rows = issue_growth.prioritize(rows, docs, policy=growth, matches=matches)
        except (ValueError, KeyError, TypeError, AttributeError, RecursionError, OverflowError) as exc:
            # An invalid provider response is a charged failure, not a
            # permanently replayable successful page. Disk/DB errors retry.
            with db:
                periodical_resume.rotate(db, features, number)
                db.execute("UPDATE searches SET state='invalid_response' WHERE id=?", (number,))
            raise InvalidResponse("invalid catalogue documents") from exc
        if "continuation" in features:
            if not stats["accepted"]:
                return {"state": "empty", "topic": event["topic"], "query_sha256": event["sha"],
                        "query_receipt": fingerprint(proof), "diagnostics": stats}
            ready = db.execute("SELECT * FROM searches WHERE id=?", (number,)).fetchone()
            return {**self._emit(db, ready, demand, sealed), "diagnostics": stats}
        distribution = Counter()
        with db:
            db.execute("BEGIN IMMEDIATE")
            for row in _insert_editions(self.program, db, rows, number, stats):
                distribution[row[1]] += 1
                stats["guide_hits"] += int(self.program.guide_title(docs[row[3]]["title"]))
                if row[3] in matches:
                    accepted_titles[matches[row[3]]] += 1
            accepted = sum(distribution.values())
            stats = {**stats, "id": number, "received": len(docs), "accepted": accepted,
                     "series": len(distribution), "top": distribution.most_common(3)}
            if "capacity" in features:
                stats["capacity"] = features["capacity"]
            if "recovery" in features:
                stats["recovery"] = features["recovery"]
            if growth:
                stats["issue_growth"] = dict(schema=growth["schema"], policy=fingerprint(growth),
                                             trial=event["topic"].startswith(issue_growth.PREFIX),
                                             accepted_titles=dict(accepted_titles))
            elif features.get("issue_growth_invalid"):
                stats["issue_growth"] = {"state": "invalid_config_using_d112"}
            require(sum(stats.get(k, 0) for k in ("accepted", "other_exclusions", "reserved", "duplicates"))
                    == len(docs), "catalogue counts disagree")
            self.program.save(db, "diagnostics69", (self.program.stored(db, "diagnostics69", []) + [stats])[-64:])
            db.execute("""UPDATE searches SET state=?,received=?,found=?,added=?,total=?,diagnostics=?
                          WHERE id=?""",
                       ("staged" if accepted else "ok", len(docs), proof["found"], accepted, accepted,
                        wire(stats), number))
        if not accepted:
            return {"state": "empty", "topic": event["topic"], "query_sha256": event["sha"],
                    "query_receipt": fingerprint(proof), "diagnostics": stats}
        event = db.execute("SELECT * FROM searches WHERE id=?", (number,)).fetchone()
        return {**self._emit(db, event, demand, sealed), "diagnostics": stats}

    def _emit(self, db, event, demand, sealed):
        # Persist this exact chunk before making its file visible. A failure
        # after sealing but before COMMIT replays the same name and contents.
        number, sent = event["id"], event["sent"]
        count = event["emitting"] or min(demand, event["total"] - sent)
        if not event["emitting"]:
            with db:
                db.execute("UPDATE searches SET emitting=? WHERE id=?", (count, number))
        proof = decode(event["receipt"])
        receipt_id = fingerprint(proof)
        if event["topic"].startswith(periodical_resume.PREFIX):
            rows = periodical_resume.rows(db, number, count, sent)
        else:
            rows = db.execute(f"""SELECT {self.program.COLS} FROM catalogue
                WHERE search=? ORDER BY seq LIMIT ? OFFSET ?""", (number, count, sent))
        body = bytearray()
        with _verified_slice():
            for row in rows:
                source = _descriptor(row, proof, receipt_id)
                validate_source(source, self.kind, pages=self.pages)
                body.extend(wire({**self.options, "source": source}) + b"\n")
        require(body.count(b"\n") == count, "missing staged editions")
        name = f"d112-{receipt_id}-{sent}-{count}.jsonl"
        path = self.directory / name
        _write(path, body)
        receipt = supply.seal(path, self.kind)
        if sealed:
            sealed(name, receipt)
        remaining = event["total"] - sent - count
        with db:
            db.execute("""UPDATE searches SET sent=sent+emitting,emitting=0,state=?
                          WHERE id=?""", ("staged" if remaining else "ok", number))
        return {"state": "published", "feed": name, "created": count, "remaining": remaining,
                "topic": event["topic"], "query_sha256": event["sha"], "query_receipt": receipt_id}

    @staticmethod
    def _cost(request):
        receipt = getattr(request, "receipt", None)
        if receipt is None:
            return None
        require(isinstance(receipt, dict) and len(wire(receipt)) <= 4096, "invalid query cost")
        return wire(receipt)

    def _tick(self, db, request, demand, stock):
        program, now = self.program, int(self.clock())
        sealed = getattr(request, "sealed", None)
        program.now = lambda: now
        acquired = db.execute("""SELECT * FROM searches WHERE state='acquired'
                                 AND decision IS NOT NULL ORDER BY id LIMIT 1""").fetchone()
        if acquired:
            return self._stage(db, acquired, demand, sealed=sealed)
        staged = db.execute("SELECT * FROM searches WHERE total>sent ORDER BY id LIMIT 1").fetchone()
        if not staged:
            blocked = self._legacy_shelf(db)
            if blocked:
                return blocked
            staged = db.execute("SELECT * FROM searches WHERE total>sent ORDER BY id LIMIT 1").fetchone()
        if staged:
            return self._emit(db, staged, demand, sealed)

        due = retry_epoch(db, program)
        if now < due:
            return {"state": "cooldown", "retry_after_s": due - now}
        annual = {}
        if "$omitted" in stock:
            stock = _PartialStock(stock)
        scores, live, hints = ranking(program, db, now, self.seed, self.feedback, self.kind, annual=annual)
        boost = periodical_capacity.plan(program, db, live=live, annual=annual,
                                         cohorts=self.measured, outcomes=self.query_outcomes)
        if boost:
            choice = boost.choice
        else:
            ordinary = periodical_capacity.Ordinary(db)
            choice = program.choose69(ordinary, self.seed, scores, live, hints, stock)
            choice = periodical_windows.choose(program, db, choice, now)
        # Only fresh decisions consult the operator switch. A paid response,
        # an in-flight feed chunk and a historical shelf own their old order.
        invalid_growth = False
        try:
            growth = issue_growth.load(self.root / "growth.json")
        except (OSError, ValueError, RecursionError):
            # A malformed optional trial must not interrupt ordinary supply.
            growth, invalid_growth = None, True
        if growth and not boost:
            choice = issue_growth.choose(_growth_queries(program, db, growth), db, choice, now, policy=growth)
        recovery = None
        if not boost:
            choice, recovery = periodical_recovery.choose(
                program, db, choice, interval=self.recovery_interval, live=live,
                hints=hints, stock=stock, annual=annual, seed=self.seed, scores=scores,
                feedback=self.feedback, kind=self.kind)
        previous = None if boost else periodical_resume.choose(self, db, scores, choice)
        if previous:
            topic, link, selection = previous
        elif choice:
            topic, link = choice
        else:
            return {"state": "sources_exhausted"}
        _query_page(link)
        features = {"seed": fingerprint(self.seed), "release": _MANIFEST, "hints": hints, "stock": stock,
                    "live": live, "cohorts": fingerprint(program.REFERENCE112), "fresh_sample": True}
        if boost:
            features["capacity"] = boost.trace
        if recovery and not previous:
            features["recovery"] = recovery
        if previous:
            features["continuation"] = selection
        elif growth:
            features["issue_growth"] = growth
        elif invalid_growth:
            features["issue_growth_invalid"] = True
        decision = fingerprint(features)
        with db:
            saved = db.execute("INSERT OR IGNORE INTO decisions VALUES(?,?)", (decision, wire(features))).rowcount
            number = db.execute("""INSERT INTO searches(at,topic,url,state,decision)
                VALUES(?,?,?,'started',?)""", (now, topic, link, decision)).lastrowid
        start = time.monotonic()
        try:
            raw = request(link)
            elapsed = round(time.monotonic() - start, 3)
            if raw is None:
                # A provider refusal before grant is neither a failed search
                # nor an ordinary turn for D112 exploration.
                with db:
                    db.execute("DELETE FROM searches WHERE id=?", (number,))
                    if saved:
                        db.execute("DELETE FROM decisions WHERE digest=?", (decision,))
                return {"state": "provider_wait"}
            try:
                require(not program.soft87(raw), "catalogue provider throttle")
                proof = _proof(raw, self.kind, topic, link, int(self.clock()))
            except (ValueError, KeyError, TypeError, AttributeError, RecursionError, OverflowError) as exc:
                raise InvalidResponse("invalid catalogue response") from exc
            if (cost := self._cost(request)) and (attempt := decode(cost).get("attempt_id")):
                proof["query_attempt"] = identifier(attempt)
            _write(self.pages / (proof["query_sha256"] + ".json"), raw)
        except Exception as exc:
            with db:
                periodical_resume.rotate(db, features, number)
                db.execute("UPDATE searches SET state=?,elapsed=?,cost=? WHERE id=? AND state='started'",
                           (type(exc).__name__, round(time.monotonic() - start, 3), self._cost(request), number))
            raise
        with db:
            db.execute("""UPDATE searches SET state='acquired',sha=?,elapsed=?,receipt=?,cost=?
                          WHERE id=? AND state='started'""",
                       (proof["query_sha256"], elapsed, wire(proof), self._cost(request), number))
        event = db.execute("SELECT * FROM searches WHERE id=?", (number,)).fetchone()
        return self._stage(db, event, demand, raw=raw, sealed=sealed)

    def tick(self, request, *, demand, stock=None):
        if not integer(demand):
            return {"state": "buffered", "created": 0, "remaining": 0, "feed": None}
        with collector_lock(self.path), database(self.path) as db:
            result = self._tick(db, request, demand, {} if stock is None else stock)
        return {"created": 0, "remaining": 0, "feed": None, **result}
