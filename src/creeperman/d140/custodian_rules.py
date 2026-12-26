"""Authority-side adapters for date-bearing catalogue and native crawl records.

The caller authenticates the input/receipt against the commissioned operation.
This module replays the retained bytes, checks per-item subject and date, and
delegates hostname policy and exportability to the existing reviewer. It has
no network, baseline, accepted-ledger or settlement side effects.
"""
from __future__ import annotations

import csv
import hashlib
import io
import re
from datetime import date, datetime
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

from .. import source_review
from ..competition_export import _classify
from ..core import YEARS, canonical, url_host
from .common import require

PANDORA_VERSION = "d140.nla-pandora.instance.v1"
ARQUIVO_VERSION = "d140.arquivopt.pwa9609.vid-url-timestamp.v1"
WEBKB_VERSION = "d140.cmu.webkb.http-date.v1"
JISC_VERSION = "d140.ukwa.jisc.host-linkage.v1"
_NLA = {"pandora.nla.gov.au", "www.pandora.nla.gov.au"}
_MONTHS = {name: i for i, month in enumerate(
    "january february march april may june july august september october november december".split(), 1)
           for name in (month[:3], month)}
_MONTHS["sept"] = 9
_CALENDAR = re.compile(
    r"\b(?:(\d{1,2})\s+([A-Za-z]{3,9})\s+(\d{4})|(\d{4})-(\d\d)-(\d\d))\b")
_REPLAY = re.compile(r"/web/([0-9]{14})id_/(https?://.+)", re.ASCII | re.I)


def _hash(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _authority(url):
    require(isinstance(url, str) and not re.search(r"[\s\\\x00-\x1f\x7f]", url), "invalid custody URL")
    p = urlsplit(url)
    require(p.scheme in ("http", "https") and p.hostname and "@" not in p.netloc
            and p.port in (None, 80 if p.scheme == "http" else 443), "invalid custody origin")
    return p


def _recovery(url):
    """Separate retrieval time from the named catalogue or dataset resource."""
    p = _authority(url)
    if p.hostname != "web.archive.org":
        return url, None
    replay = _REPLAY.fullmatch(p.path)
    require(replay and not p.query and not p.fragment, "raw archive recovery URL required")
    return replay[2], datetime.strptime(replay[1], "%Y%m%d%H%M%S")


def _catalogue(url, tep):
    original, custody = _recovery(url)
    p = _authority(original)
    m = re.fullmatch(r"/tep/([0-9]+)/?", p.path)
    require(p.hostname in _NLA and m and not p.query and not p.fragment
            and (tep is None or m[1] == str(tep)), "PANDORA title ID or origin mismatch")
    return original, custody, m[1]


def _instance(link, catalogue, tep):
    # Relative instance references are relative to the original NLA page,
    # not to any IA recovery wrapper.
    link = link.strip()
    if not link or re.search(r"[\x00-\x1f\\]", link) or link.startswith("///"):
        raise ValueError("ambiguous instance link")
    resolved = urljoin(catalogue, link)
    if re.search(r"(?:^|/)\.{1,2}(?:/|$)", urlsplit(link).path):
        raise ValueError("ambiguous instance path")
    p = _authority(resolved)
    if p.hostname not in _NLA:
        raise ValueError("not an NLA instance")
    pan = re.fullmatch(r"/pan/([0-9]+)/([0-9]{8})(?:-([0-9]{4}))?/(.+)", p.path)
    legacy = re.fullmatch(r"/(nph-arch|parchive)/([0-9]{4})/[A-Z]([0-9]{4})-([A-Za-z]{3})-([0-9]{1,2})/(.+)",
                          p.path)
    if pan and pan[1] == tep:
        stamp = datetime.strptime(pan[2] + (pan[3] or "0000"), "%Y%m%d%H%M")
        dt, form, target = stamp.date(), "pan", pan[4]
    elif legacy and legacy[2] == legacy[3]:
        dt = date(int(legacy[3]), _MONTHS.get(legacy[4].lower(), 0), int(legacy[5]))
        form, target = legacy[1], legacy[6]
    else:
        raise ValueError("unsupported or mismatched PANDORA locator")
    if p.query:
        target += "?" + p.query
    if p.fragment:
        target += "#" + p.fragment
    explicit = target.lower().startswith(("http://", "https://"))
    original = target if explicit else "http://" + target
    if "@" in urlsplit(original).netloc:
        raise ValueError("ambiguous archived target")
    hostname = url_host(original)
    if re.search(r"\.(?:pdf|html?|txt|gif|jpe?g)$", hostname):
        raise ValueError("file in place of archived host")
    return resolved, form, dt, target, original, hostname, explicit


def _paired_date(before, label, after):
    """Do not use a title, subject period or adjacent issue as the date."""
    before = before.strip()
    if re.search(r"\b(?:not|never|failed|unavailable|pending)\b[^.!?]*\barchived\b", before, re.I):
        return None
    if re.search(r"\barchived\s*:?\s*$", before, re.I):
        text = label
    elif m := re.match(r"\s*[-,;:]?\s*archived\b\s*:?\s*", after, re.I):
        text = after[m.end():]
    elif m := re.match(r"\s*archived\b\s*:?\s*", label, re.I):
        text = label[m.end():]
    elif m := re.fullmatch(r"archived\s*:?\s*(.+?)\s*[-,;:]?", before, re.I | re.S):
        text = m[1]
    else:
        return None
    found = list(_CALENDAR.finditer(text))
    if len(found) != 1:
        return None
    value = found[0]
    if value[1]:
        stamp = date(int(value[3]), _MONTHS.get(value[2].lower(), 0), int(value[1]))
    else:
        stamp = date(int(value[4]), int(value[5]), int(value[6]))
    return stamp, value[0]


class _Entries(HTMLParser):
    """Pair an anchor with its own visible Archived field, allowing inline tags."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.entries = []
        self.before = ""
        self.anchor = None
        self.in_link = False
        self.ignored = None

    def flush(self):
        if self.anchor and not self.in_link:
            self.entries.append(self.anchor)
        self.anchor = None
        self.before = ""
        self.in_link = False

    def handle_starttag(self, tag, attrs):
        if self.ignored:
            return
        if tag in {"style", "script", "template", "noscript"}:
            self.ignored = tag
        elif tag == "a":
            before = self.before
            self.flush()
            hrefs = [v for k, v in attrs if k == "href"]
            if len(hrefs) == 1 and hrefs[0]:
                self.anchor = [self.getpos(), hrefs[0], before, "", ""]
            self.in_link = True
        elif tag in {"td", "th", "tr", "p", "li", "table", "article", "section"}:
            self.flush()
        elif tag == "br":
            self.handle_data(" ")

    def handle_endtag(self, tag):
        if self.ignored:
            if tag == self.ignored:
                self.ignored = None
        elif tag == "a":
            self.in_link = False
        elif tag in {"td", "th", "tr", "p", "table", "article", "section"}:
            self.flush()

    def handle_data(self, data):
        if not self.ignored:
            if self.anchor:
                self.anchor[3 if self.in_link else 4] += data
            elif not self.in_link:
                self.before = (self.before + data)[-256:]


def pandora(data: bytes, *, source_url: str, input_sha256: str, tep: str | None = None):
    """Replay an authenticated PANDORA title page into exact dated observations."""
    require(hashlib.sha256(data).hexdigest() == input_sha256, "PANDORA input digest mismatch")
    catalogue, custody, tep = _catalogue(source_url, tep)
    parser = _Entries()
    # One codepoint per byte makes getpos() a byte-column even for old encodings.
    parser.feed(data.decode("latin1"))
    parser.close()
    parser.flush()
    rows = []
    for position, href, before, label, after in parser.entries:
        try:
            pair = _paired_date(before, label, after)
            if not pair or pair[0].year not in YEARS:
                continue
            link, form, dt, target, original, hostname, explicit = _instance(href, catalogue, tep)
            if dt != pair[0] or (custody and dt > custody.date()):
                continue
        except (ValueError, UnicodeError):
            continue
        line, column = position
        locator = f"nla:tep/{tep}#L{line}:byte-column={column}"
        witness = {"catalogue_url": catalogue, "tep": tep, "instance_url": link, "locator_format": form,
                   "label": pair[1], "date": dt.isoformat(), "target_as_archived": target,
                   "scheme_explicit": explicit, "custody_time": custody.strftime("%Y%m%d%H%M%S") if custody else None,
                   "entry_location": locator, "position": [line, column],
                   "date_basis": "NLA archived field and the same instance's native path date agree",
                   "listing": "NLA PANDORA archived title instance or issue"}
        rows.append({"version": PANDORA_VERSION, "hostname": hostname, "year": dt.year,
                     "original_url": original, "instance_url": link, "source_url": source_url,
                     "source_sha256": input_sha256, "locator_line": line, "position": [line, column],
                     "record_locator": locator, "date": dt.isoformat(), "witness": witness})
    return rows


def _review(task, record, line, context, rules, location, receipt, *, projection=None):
    require(task.get("source_url") and task.get("source_id") and task.get("origin_family")
            and location and receipt, "missing original review provenance")
    # Transport-specific receipts may be opaque references. For a supplied
    # HTTP acquisition record check its explicit identity and response too.
    if isinstance(receipt, dict) and "url" in receipt and "sha256" in receipt:
        require(receipt["url"] == task["source_url"] and receipt["sha256"] == task["input"]["sha256"]
                and receipt.get("bytes", task["input"].get("bytes")) == task["input"].get("bytes")
                and str(receipt.get("http", receipt.get("status", 200))) in {"200", "206"},
                "retrieval receipt mismatch")
    answer = source_review._decision(projection or task, record, line, context, rules, location,
                                     receipt, _hash(task))
    if answer and _classify(answer, context.binding["id"], context,
                            policy_sha256=context.policy_sha256) == ("main", None):
        return answer
    return None


def _custodian(task, row, context, receipt, location, reviewer, *, semantics, reason, graph=False):
    require(reviewer and row["source_url"] == task["source_url"]
            and row["source_sha256"] == task["input"]["sha256"], "unbound authority observation")
    witness = row["witness"]
    rule = {"id": row["version"], "profile": "custodian_record", "record_kind": row["version"],
            "source_url": row["source_url"], "input_sha256": row["source_sha256"],
            "date_locator": row["record_locator"], "year_semantics": semantics,
            "date_semantics": semantics, "reviewer": reviewer, "reason": reason,
            # Neither catalogue nor graph states a response code. A fake 200
            # would assert a different class of evidence.
            "statuses": [None]}
    record = {"hostname": row["hostname"], "observed_year": row["year"], "kind": row["version"],
              "original_url": row.get("original_url"), "record_locator": row["record_locator"],
              "date_semantics": semantics, "year_evidence_for_target": True,
              "source_sha256": row["source_sha256"], "crawl_date": row["date"], "date_precision": "day"}
    if graph:
        record.update({k: witness[k] for k in ("graph_role", "source_hostname", "target_hostname")})
        record["graph_crawl_year"] = row["year"]
    else:
        record["position"] = row["position"]
    result = _review(task, record, row["locator_line"], context, [rule], location, receipt,
                     projection={**task, "format": "observations"})
    if result:
        result["evidence"]["witness"] = witness
        if graph:
            result["evidence_type"] = "historical_graph"
        result["evidence_id"] = _hash({"review": result["evidence_id"], "witness": witness})
    return result


def pandora_decisions(data, *, task, context, receipt, location, reviewer, tep=None):
    """Reparse the bytes at the authority. Never trust worker-supplied year fields."""
    require(task["input"].get("bytes", len(data)) == len(data), "PANDORA input length mismatch")
    rows = pandora(data, source_url=task["source_url"], input_sha256=task["input"]["sha256"], tep=tep)
    return [result for row in rows if (result := _custodian(
        task, row, context, receipt, location, reviewer, semantics="nla_native_instance_date",
        reason="National Library of Australia PANDORA per-site archive instance, paired date and target"))]


def retained_decision(*, task, record, line, context, rules, location, receipt):
    """For an authenticated retained parser row, replay existing approved profiles.

    Use only with the committed original and parser receipts. No new source
    scope or MIME/status policy is inferred from a worker's description.
    """
    if task["format"] in {"warc", "arc"} or (record.get("time_envelope") or {}).get("source_kind") in {"warc", "arc"}:
        return None
    native = {"native_page", "native_snapshot", "capture_index", "archive_index",
              "archive_derivative", "dated_graph", "dated_web_graph", "dated_directory"}
    profiles = [r for r in rules if r.get("profile") in native]
    return _review(task, record, line, context, profiles, location, receipt)


def _bound_data(data, task):
    require(len(data) == task["input"]["bytes"]
            and hashlib.sha256(data).hexdigest() == task["input"]["sha256"], "unbound original bytes")


def jisc_source(url):
    original, _ = _recovery(url)
    p = _authority(original)
    require((p.hostname == "britishlibrary.github.io" and p.path.startswith("/data.bl.uk/ukwa.ds.2/host-linkage/")
             or p.hostname == "data.bl.uk" and p.path.startswith("/ukwa.ds.2/host-linkage/")
             or p.hostname == "www.webarchive.org.uk" and p.path in {
                 "/datasets/ukwa.ds.2/linkage/host-linkage.tsv.gz",
                 "/datasets/ukwa.ds.2/linkage/bl-uk-linkage.tsv"})
            and not p.query and not p.fragment and not p.path.endswith("/")
            and not any(part in (".", "..") for part in p.path.split("/")), "unbound UKWA host linkage source")


def jisc_decisions(data, *, task, context, receipt, location, reviewer):
    """Revisit exact graph endpoints under the existing JISC role contract."""
    from ..extract import extract

    _bound_data(data, task)
    records = extract(None, "jisc", stream=io.BytesIO(data))
    yield from jisc_records(records, task=task, context=context, receipt=receipt,
                            location=location, reviewer=reviewer)


def jisc_records(records, *, task, context, receipt, location, reviewer):
    """Share the role and year checks between whole originals and certified extracts."""
    require(reviewer and task["format"] == "jisc", "invalid jisc review")
    jisc_source(task["source_url"])
    rule = {"id": JISC_VERSION, "profile": "dated_graph", "reviewer": reviewer,
            "source_url": task["source_url"], "input_sha256": task["input"]["sha256"],
            "reason": "British Library JISC web host graph with source crawl year and explicit link endpoints",
            "date_semantics": "source_capture_year", "date_locator": "year|source|target in column 1",
            "year_semantics": "Source crawl year of this directed edge", "graph_roles": ["source", "target"]}
    for record, error in records:
        if error or not record or record["observed_year"] not in YEARS:
            continue
        line = int(record["locator"].removeprefix("line:"))
        result = retained_decision(task=task, record=record, line=line, context=context,
                                   rules=[rule], location=location, receipt=receipt)
        if result:
            result["evidence"]["link_count"] = record["link_count"]
            result["evidence"]["link_count_unit"] = record["link_count_unit"]
            result["evidence_id"] = _hash({"base": result["evidence_id"], "role": record["graph_role"]})
            yield result


def webkb_source(url):
    source, _ = _recovery(url)
    p = _authority(source)
    require(p.hostname == "www.cs.cmu.edu"
            and re.fullmatch(r"/afs/(?:cs\.cmu\.edu|cs)/project/theo-20/www/data/webkb-data\.gtar\.gz", p.path)
            and not p.query and not p.fragment, "not the CMU WebKB original")


def webkb_decisions(data, *, task, context, receipt, location, reviewer):
    """Review the actual CMU collection's page subjects, not their outlinks."""
    from ..extract import clue, page_rows

    _bound_data(data, task)
    require(reviewer and task["format"] == "webkb-tar", "invalid webkb review")
    webkb_source(task["source_url"])
    rule = {"id": WEBKB_VERSION, "profile": "native_page", "reviewer": reviewer,
            "source_url": task["source_url"], "input_sha256": task["input"]["sha256"],
            "reason": "CMU WebKB original HTTP Date bound to the archived page URL",
            "date_semantics": "original_http_date", "date_locator": "member header Date"}
    for n, page in enumerate(page_rows(None, "webkb-tar", stream=io.BytesIO(data)), 1):
        if page["temporal"]["observation_year"] not in YEARS:
            continue
        try:
            record = clue(page["url"], page["year"], "source_page_hint", page["locator"],
                          date_semantics=page["date_semantics"], time_envelope=page["time_envelope"])
        except ValueError:
            continue
        result = retained_decision(task=task, record=record, line=n, context=context,
                                   rules=[rule], location=location, receipt=receipt)
        if result:
            yield result


def arquivo_rows(data, *, input_sha256):
    """Screen the PWA9609 *original URL* mapping, never reconstruct from SURT.

    The mapping contains distinct subcollections. The caller must authenticate
    the release and its subcollection-specific meaning before direct review.
    """
    require(hashlib.sha256(data).hexdigest() == input_sha256, "Arquivo mapping digest mismatch")
    seen = set()
    for line, raw in enumerate(io.BytesIO(data), 1):
        try:
            fields = next(csv.reader([raw.decode("utf8")], strict=True))
            if len(fields) != 3:
                continue
            vid, url, stamp = fields
            match = re.fullmatch(r"id[0-9]+index([0-9]+)", vid)
            if not match or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}", stamp):
                continue
            captured = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S")
            if captured.year not in YEARS or "@" in urlsplit(url).netloc:
                continue
            hostname = url_host(url)
        except (csv.Error, UnicodeError, StopIteration, ValueError):
            continue
        require(vid not in seen, "ambiguous Arquivo version ID")
        seen.add(vid)
        locator = f"pwa9609:vid-url-timestamp.csv#L{line}:{vid}"
        yield {"version": ARQUIVO_VERSION, "hostname": hostname, "year": captured.year,
               "source_sha256": input_sha256, "original_url": url, "date": captured.date().isoformat(),
               "locator_line": line, "position": [line, 0], "record_locator": locator,
               "witness": {"entry_location": locator, "version_id": vid, "index": int(match[1]),
                           "listing": "Arquivo.pt PWA9609 document version, original URL and timestamp",
                           "date_basis": "version timestamp in column 3", "timestamp": stamp,
                           "row_sha256": hashlib.sha256(raw).hexdigest()}}


def arquivo_source(url):
    p = _authority(url)
    require(p.hostname == "raw.githubusercontent.com"
            and re.fullmatch(r"/arquivo/TestCollection/(?:refs/heads/)?(?:master|main|[0-9a-f]{40})/vid-url-timestamp\.csv",
                             p.path) and not p.query and not p.fragment, "unknown Arquivo mapping source")


def arquivo_decisions(data, *, task, context, receipt, location, reviewer, capture_indexes):
    """Replay a pinned official release and expressly documented capture indexes.

    capture_indexes maps integer subcollection numbers to their approved
    capture-time provenance. In particular, a migrated file mtime has no
    capture semantics. A public mirror or a list of SURTs is not a release.
    """
    _bound_data(data, task)
    url = task["source_url"]
    arquivo_source(url)
    require(isinstance(capture_indexes, dict) and all(
        type(k) is int and isinstance(v, str) and v.strip() for k, v in capture_indexes.items()),
        "capture date provenance required for each subcollection")
    for row in arquivo_rows(data, input_sha256=task["input"]["sha256"]):
        provenance = capture_indexes.get(row["witness"]["index"])
        if not provenance:
            continue
        row["source_url"] = url
        row["witness"]["capture_time_provenance"] = provenance
        result = _custodian(task, row, context, receipt, location, reviewer,
                            semantics="arquivo_pwa9609_version_capture_timestamp",
                            reason="Arquivo.pt document version with an original URL and its own capture timestamp")
        if result:
            yield result
