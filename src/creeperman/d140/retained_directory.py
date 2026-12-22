"""Plan and verify DMOZ and Yahoo! directory captures from retained CDX pages.

Only the controller supplies the trusted index SHA and historical exclusions.
A source is one exact timestamp + original URL. The compressed CDX length and
legacy payload digest describe the indexed capture, not the replay transport.
The resulting listings require independent directory review. A listing never
claims a crawl, launch date, or verified response for the linked website.
"""
from __future__ import annotations

import base64
from collections import defaultdict
from datetime import timezone
from email.utils import parsedate_to_datetime
import hashlib
from html.parser import HTMLParser
import json
import re
from urllib.parse import parse_qsl, unquote, urlsplit, urlunsplit

from .. import source_semantics
from ..core import YEARS, timestamp_year, url_host
from ..source_network import public_url
from . import protocol
from .common import MIB, digest, fingerprint, integer, require, wire

VERSION = "retained-directory-v1"
PROVIDER = "web.archive.org"
CONTRACT = "retained-directory-html-v1"
INDEX_FIELDS = ("timestamp", "original", "statuscode", "mimetype", "digest", "length")
MAX_PAGE = 4 * MIB
MAX_INDEX = 8 * MIB
_SECTIONS = {"dmoz.org": ("Regional", "World", "Business", "Computers", "Arts", "Science",
                          "Society", "Shopping"), "dir.yahoo.com": ("Regional",)}
_REPLAY = re.compile(r"https://web\.archive\.org/web/([0-9]{14})id_/(https?://.+)")
_STRICT = re.compile(r"[\x00-\x20\x7f\\<>\"#]")
_BASE32 = re.compile(r"[A-Z2-7]{32}")


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _checked(body, receipt, pin, limit):
    """Accept a complete, independently pinned old transfer or a new native receipt."""
    require(isinstance(body, bytes) and 0 < len(body) <= limit and isinstance(receipt, dict),
            "missing or oversized directory material")
    require(digest(pin) == _sha(body) == receipt.get("sha256"), "different retained directory body")
    codes = [receipt[k] for k in ("status", "http", "code") if k in receipt]
    require(codes and all(type(v) is int and v == 200 for v in codes)
            and receipt.get("state", "received") in ("received", "prior")
            and all(receipt.get(k, 0) == 0 for k in ("exit", "curl_exit"))
            and not receipt.get("error") and receipt.get("complete", True) is True,
            "incomplete directory request")
    url = receipt.get("url")
    require(isinstance(url, str) and public_url(url) == url == receipt.get("final_url", url),
            "unexpected directory redirect")
    if "bytes" in receipt:
        require(integer(receipt["bytes"], 1) == len(body), "different directory byte count")
    else:
        # Historical curl n counted transferred (possibly compressed) bytes.
        integer(receipt.get("n"), 1)
        require(receipt.get("exit") == 0, "missing historical transfer result")
    return url


def _directory_url(original):
    require(isinstance(original, str) and original.isascii() and len(original) <= 4096
            and not _STRICT.search(original) and "?" not in original, "invalid directory URL")
    parsed = urlsplit(original)
    host = parsed.hostname
    require(host in ("dmoz.org", "www.dmoz.org", "dir.yahoo.com") and parsed.scheme in ("http", "https")
            and parsed.netloc.lower() in (host, host + (":80" if parsed.scheme == "http" else ":443")),
            "foreign directory authority")
    path = parsed.path
    require(not re.search(r"%(?![a-fA-F0-9]{2})|%(?:2f|5c|25|3f|23)", path, re.I)
            and "//" not in path and not set(unquote(path).split("/")).intersection((".", ".."))
            and not re.search(r"[\x00-\x1f\x7f]", unquote(path)), "ambiguous directory path")
    family = host.removeprefix("www.")
    section = next((s for s in _SECTIONS[family] if path.lower().startswith("/" + s.lower() + "/")), None)
    require(section is not None, "outside retained directory sections")
    # Never merge www/non-www, case-sensitive paths or different capture times.
    path = re.sub(r"%[a-fA-F0-9]{2}", lambda m: m[0].upper(), path)
    return urlunsplit((parsed.scheme, host, path, "", "")), family, section


def capture_key(original, stamp):
    require(isinstance(stamp, str) and timestamp_year(stamp) in YEARS, "outside directory years")
    return fingerprint([_directory_url(original)[0], stamp])


def replay_key(url):
    matched = _REPLAY.fullmatch(url) if isinstance(url, str) else None
    require(matched, "expected exact directory replay URL")
    return capture_key(matched[2], matched[1])


def _index_scope(url):
    p = urlsplit(url)
    require((p.scheme, p.netloc, p.path) == ("https", PROVIDER, "/cdx/search/cdx"),
            "unapproved CDX source")
    pairs = parse_qsl(p.query, keep_blank_values=True, strict_parsing=True, max_num_fields=16)
    params = dict(pairs)
    require(len(params) == len(pairs) and params.get("output") == "json"
            and params.get("fl") == ",".join(INDEX_FIELDS) and params.get("collapse") == "urlkey"
            and params.keys() <= {"url", "output", "fl", "from", "to", "matchType", "collapse",
                                 "showResumeKey", "resumeKey", "limit", "page", "pageSize"},
            "different CDX projection")
    target = params.get("url", "")
    require((target.endswith("/*") and "matchType" not in params)
            or (target.endswith("/") and params.get("matchType") == "prefix"),
            "expected a directory CDX prefix")
    scope = target.removesuffix("*")
    require(scope in {family + "/" + section + "/" for family, group in _SECTIONS.items() for section in group},
            "unapproved CDX prefix")
    start, end = params.get("from"), params.get("to")
    require(all(isinstance(v, str) and re.fullmatch(r"\d{4}", v) and int(v) in YEARS for v in (start, end))
            and start <= end, "unbound CDX years")
    return scope, int(start), int(end)


def _location(sha256, request, data_row, stamp, original, indexed_digest, length):
    normalized, family, section = _directory_url(original)
    require(isinstance(stamp, str) and (year := timestamp_year(stamp)) in YEARS
            and isinstance(indexed_digest, str) and _BASE32.fullmatch(indexed_digest),
            "invalid directory index row")
    return dict(schema=VERSION, index_sha256=digest(sha256), request_sha256=digest(request),
                data_row=integer(data_row, 1), family=family, section=section, stamp=stamp, year=year,
                original=original, canonical=normalized, key=fingerprint([normalized, stamp]),
                replay_url=f"https://{PROVIDER}/web/{stamp}id_/{normalized}",
                indexed_digest=indexed_digest, indexed_length=integer(length, 1))


def index_rows(body, receipt, *, expected_sha256):
    """Yield only witnessed original 200 text/html captures. Row 1 follows the header."""
    url = _checked(body, receipt, expected_sha256, MAX_INDEX)
    scope, start, end = _index_scope(url)
    rows = json.loads(body.decode("utf8"))
    require(isinstance(rows, list) and rows and rows[0] == list(INDEX_FIELDS), "different CDX columns")
    request = fingerprint([url, expected_sha256])
    for num, row in enumerate(rows[1:], 1):
        # A paginated JSON response may end in delimiter and cursor rows.
        if not isinstance(row, list) or len(row) != 6 or not all(isinstance(v, str) for v in row):
            continue
        stamp, original, code, mime, sha1, length = row
        if code != "200" or mime.lower() != "text/html" or not re.fullmatch(r"[1-9][0-9]{0,11}", length):
            continue
        try:
            item = _location(expected_sha256, request, num, stamp, original, sha1, int(length))
        except (ValueError, UnicodeError):
            continue
        if scope == item["family"] + "/" + item["section"] + "/" and start <= item["year"] <= end:
            yield item


def resolve(item, body, receipt, *, expected_sha256):
    """Rebind a worker locator to the original controller-owned CDX response."""
    for actual in index_rows(body, receipt, expected_sha256=expected_sha256):
        if actual["data_row"] == item["data_row"]:
            require(wire(actual) == wire(item), "different retained CDX locator")
            return actual
    raise ValueError("missing eligible CDX row")


def _validate(item):
    expected = _location(item["index_sha256"], item["request_sha256"], item["data_row"], item["stamp"],
                         item["original"], item["indexed_digest"], item["indexed_length"])
    require(wire(item) == wire(expected), "inconsistent directory locator")


def select(rows, *, excluded=(), exclude_digests=(), limit=None):
    """Stream controller-verified rows, after global first-use and content-year exclusions.

    excluded contains capture keys (including replay_key(url) for past requests).
    exclude_digests contains (year, indexed_digest) for retained payloads.
    """
    keys = {digest(k) for k in excluded}
    bodies = set(exclude_digests)
    if limit is not None:
        integer(limit)
    count = 0
    if limit == 0:
        return
    for item in rows:
        _validate(item)
        identity = item["key"]
        version = (item["year"], item["indexed_digest"])
        duplicate = identity in keys or version in bodies
        keys.add(identity)
        bodies.add(version)
        if duplicate:
            continue
        yield item
        count += 1
        if count == limit:
            return


def worker_task(item, *, source_db=None, data_kind="recorded", durability="local-durable"):
    """Admit a selected locator through the existing native HTML task boundary.

    A caller still has to route the exact replay provider through its permitted
    account. No network or source queue operations are performed here.
    """
    _validate(item)
    source_url = item["replay_url"]
    stamp = item["stamp"]
    locator = "cdx:" + item["index_sha256"] + ":row:" + str(item["data_row"])
    record = dict(identity=item["key"], url=source_url, metadata_locator=locator,
                  date_fields=[dict(dateType="Collected", date=f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:8]}")])
    source = dict(source_id="directory:" + item["key"], source_url=source_url, format="html",
                  origin_family="archived-directory-" + item["family"], source_role="original",
                  source_locator=locator, source_semantics=source_semantics.describe(record))
    return protocol.admitted(source, provider=PROVIDER, contract=CONTRACT, data_kind=data_kind,
                             transport="https", durability=durability, input_max_bytes=MAX_PAGE, source_db=source_db)


def verify_task(task, item, *, source_db=None):
    expected = worker_task(item, source_db=source_db, data_kind=task["data_kind"], durability=task["durability"])
    require(wire(task) == wire(expected), "different directory task")
    return expected


_SAFE_RESPONSE = {"content-type", "content-length", "memento-datetime", "link", "location",
                  "x-archive-wayback-runtime-error", "content-encoding", "content-range"}


def _response_fields(status, pairs):
    require(status == 200, "failed directory replay")
    grouped = defaultdict(list)
    for name, value in pairs:
        key = name.lower()
        if key in _SAFE_RESPONSE:
            require(isinstance(value, str) and not re.search(r"[\r\n\x00]", value), "bad replay header")
            grouped[key].append(value.strip())
    require(not {"location", "x-archive-wayback-runtime-error", "content-range"}.intersection(grouped)
            and all(len(values) == 1 for k, values in grouped.items() if k != "link")
            and {"link", "memento-datetime", "content-type"} <= grouped.keys(),
            "ambiguous or missing directory headers")
    require(grouped["content-type"][0].split(";", 1)[0].strip().lower() == "text/html"
            and grouped.get("content-encoding", ["identity"])[0].lower() == "identity",
            "not an unencoded HTML replay")
    datestring = grouped["memento-datetime"][0]
    try:
        date = parsedate_to_datetime(datestring)
    except (ValueError, OverflowError, TypeError) as exc:
        raise ValueError("invalid directory memento date") from exc
    require(date.tzinfo is not None, "ambiguous directory memento timezone")
    stamp = date.astimezone(timezone.utc).strftime("%Y%m%d%H%M%S")
    originals = [m[1] for link in grouped["link"] for m in re.finditer(
        r'(?:^|,)\s*<([^<>]+)>\s*;\s*rel\s*=\s*(?:"original"|original)(?=\s*(?:[,;]|$))', link, re.I)]
    require(len(originals) == 1, "missing or ambiguous original relation")
    key, escaped = _header_key(originals[0], stamp)
    length = grouped.get("content-length", [None])[0]
    require(length is None or re.fullmatch(r"[1-9][0-9]*", length), "bad directory replay length")
    return dict(status=200, original=originals[0], stamp=stamp, key=key, escaped=escaped,
                mime="text/html", length=int(length) if length else None)


def _header_key(original, stamp):
    # A legacy Link header may quote the percent signs in Latin-1 octets.
    # Permit this in the *relation only*, never for a requested URL, ASCII
    # characters, delimiters or paths. The payload digest is then mandatory.
    normalized = re.sub(r"%25(?=[89A-Fa-f][0-9A-Fa-f])", "%", original)
    return capture_key(normalized, stamp), normalized != original


def header_proof(status, pairs):
    """Whitelist replay facts before persistence. Supply original getheaders() pairs, not a flattened dict."""
    return wire(_response_fields(status, pairs))


def _headers(raw, pin):
    require(isinstance(raw, bytes) and 0 < len(raw) <= 128 * 1024 and _sha(raw) == digest(pin),
            "unbound directory replay headers")
    if raw.startswith(b"{"):
        data = json.loads(raw)
        require(wire(data) == raw and set(data) == {"status", "original", "stamp", "key", "mime", "length", "escaped"}
                and data["status"] == 200 and data["mime"] == "text/html"
                and type(data["escaped"]) is bool
                and _header_key(data["original"], data["stamp"]) == (data["key"], data["escaped"])
                and (data["length"] is None or integer(data["length"], 1)), "invalid replay header proof")
        return data
    # Retained curl headers may include one proxy CONNECT response. Do not
    # combine headers across redirects and never expose cookies or routing data.
    blocks = re.split(r"\r?\n\r?\n", raw.decode("latin1").strip())
    if len(blocks) == 2 and re.fullmatch(r"HTTP/1\.[01] 200 Connection established",
                                        blocks[0].splitlines()[0], re.I):
        blocks.pop(0)
    require(len(blocks) == 1, "unexpected replay response chain")
    status, *lines = blocks[0].splitlines()
    require(re.fullmatch(r"HTTP/(?:1\.[01]|2(?:\.0)?) 200(?: .*)?", status), "failed directory response")
    require(all(re.match(r"^[A-Za-z0-9_-]+:", line) for line in lines), "ambiguous response headers")
    return _response_fields(200, [line.split(":", 1) for line in lines])


_YAHOO = re.compile(r"https?://srd\.yahoo\.com/drst/([0-9]+)/\*(https?://.+)", re.I)


def _website(href, family):
    target = href
    if family == "dir.yahoo.com":
        wrapped = _YAHOO.fullmatch(href)
        if not wrapped:
            return
        target = wrapped[2]
    if (not target.isascii() or len(target) > 4096 or re.search(r'[\s\x00-\x1f\x7f\\"<>]', target)
            or not re.match("https?://", target, re.I)):
        return
    try:
        p = urlsplit(target)
        if p.username is not None or p.password is not None or p.port == 0:
            return
        host = url_host(target)
    except (ValueError, UnicodeError):
        return
    if host in ("rd.yahoo.com", "srd.yahoo.com", "web.archive.org") or any(
            host == domain or host.endswith("." + domain) for domain in ("dmoz.org", "dir.yahoo.com")):
        return
    return host, target


class _Entries(HTMLParser):
    """Recognize the independent listing block, not generic outbound anchors.

    The 1999–2001 DMOZ and 2000–2001 Yahoo! templates use HR followed
    immediately by UL and a primary link per LI. Search boxes, subcategory
    tables, inline citations, navigation and news sections are separate.
    """
    _excluded = {"script", "style", "template", "noscript", "textarea", "pre", "code", "object", "svg",
                 "iframe", "nav", "aside", "header", "footer", "form"}

    def __init__(self, raw, family):
        super().__init__(convert_charrefs=True)
        self.family = family
        self.lines = [0] + [i + 1 for i, b in enumerate(raw) if b == 10]
        self.raw = raw
        self.titles, self.rows = [], []
        self.in_title = self.body = self.after_hr = self.primary = False
        self.body_count = self.level = 0
        self.anchor = self.suppressed = None
        self.feed(raw.decode("latin1"))
        self.close()

    def handle_starttag(self, tag, attrs):
        if self.suppressed:
            return
        after_hr, primary = self.after_hr, self.primary
        self.after_hr = self.primary = False
        if tag in self._excluded:
            self.suppressed = tag
            self.anchor = None
        elif tag == "title":
            self.in_title = True
            self.titles.append("")
        elif tag == "body":
            self.body = True
            self.body_count += 1
        elif not self.body:
            return
        elif tag == "hr":
            self.after_hr = True
            self.anchor = None
            self.level = 0
        elif tag == "ul":
            if self.level or (after_hr and not attrs):
                self.level += 1
        elif tag == "li":
            self.primary = self.level == 1
            self.anchor = None
        elif tag == "a":
            self.anchor = None
            hrefs = [v for k, v in attrs if k == "href"]
            if primary and self.level == 1 and len(hrefs) == 1 and hrefs[0]:
                field = _website(hrefs[0], self.family)
                if field:
                    line, column = self.getpos()
                    start = self.lines[line-1] + column
                    self.anchor = (field, hrefs[0], line, start, self.get_starttag_text(), [])

    def handle_endtag(self, tag):
        if self.suppressed:
            if self.suppressed == tag:
                self.suppressed = None
            return
        self.primary = self.after_hr = False
        if tag == "title":
            self.in_title = False
        elif tag == "body":
            self.body = False
            self.level = 0
            self.anchor = None
        elif tag == "ul" and self.level:
            self.level -= 1
            self.anchor = None
        elif tag == "li":
            self.anchor = None
        elif tag == "a" and self.anchor:
            (host, url), href, line, offset, tag_text, parts = self.anchor
            label = " ".join("".join(parts).split())
            self.anchor = None
            if not (self.body and self.level == 1 and label):
                return
            raw = tag_text.encode("latin1")
            require(self.raw[offset:offset+len(raw)] == raw, "unbound directory field")
            self.rows.append(dict(hostname=host, original_url=url, href=href, label=label,
                                  byte_offset=offset, line=line, field_bytes=len(raw), field_sha256=_sha(raw)))

    def handle_data(self, data):
        if self.suppressed:
            return
        if self.in_title:
            self.titles[-1] += data
        elif self.anchor:
            self.anchor[-1].append(data)
        elif data.strip():
            self.primary = self.after_hr = False

    def entries(self, item):
        require(len(self.titles) == self.body_count == 1 and not self.body and not self.in_title,
                "incomplete directory document")
        title = " ".join(self.titles[0].split())
        if item["family"] == "dmoz.org":
            match = re.match(r"Open Directory\s*-\s*([^:]+)(?::|$)", title, re.I)
            supported = match and match[1].strip().lower() == item["section"].lower()
            profile = "dmoz-primary-list"
        else:
            supported = re.match(r"Yahoo!\s+Regional(?:\s*>|$)", title, re.I)
            profile = "yahoo-drst-list"
        return title, profile if supported else None, self.rows if supported else []


def review_page(item, body, receipt, headers, *, expected_sha256, headers_sha256):
    """Recheck a pinned page and extract separately reviewable website fields.

    The independent replay proof is required even on a CDX SHA-1 match.
    Some early CDX payload digests differ from a verified archived replay.
    Such records are explicitly identified by their independent binding.
    """
    _validate(item)
    replay = _checked(body, receipt, expected_sha256, MAX_PAGE)
    header = _headers(headers, headers_sha256)
    require(replay_key(replay) == header["key"] == item["key"]
            and header["length"] in (None, len(body)), "different original URL, time or payload length")
    matched = base64.b32encode(hashlib.sha1(body).digest()).decode("ascii") == item["indexed_digest"]
    require(not header["escaped"] or matched, "escaped relation requires matching indexed digest")
    title, template, entries = _Entries(body, item["family"]).entries(item)
    basis = "indexed_digest" if matched else "dated_original_replay"
    return dict(schema=VERSION, capture=item, source_url=replay, source_sha256=expected_sha256,
                source_bytes=len(body), headers_sha256=headers_sha256, header_proof=header,
                body_binding=basis, indexed_digest_match=matched, title=title, template=template,
                year=item["year"], year_basis="directory_memento", rows=entries)


def verify_capture(item, *, index_body, index_receipt, index_sha256, body, receipt,
                   expected_sha256, headers, headers_sha256, task=None, source_db=None):
    """Authority-side check from independently retained CDX bytes to the listing.

    The three expected hashes are operator inputs. A worker-supplied row or
    proposed field is never treated as an approval, receipt or trusted hash.
    """
    item = resolve(item, index_body, index_receipt, expected_sha256=index_sha256)
    if task is not None:
        verify_task(task, item, source_db=source_db)
    return review_page(item, body, receipt, headers, expected_sha256=expected_sha256,
                       headers_sha256=headers_sha256)

