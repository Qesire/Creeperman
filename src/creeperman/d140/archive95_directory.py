"""Archive95 NetControl page records. Read the large release only at the operator.

Use the archive's own entry.archived UTC millisecond timestamp and the same
entry's original URL. Never assign a year to other sites mentioned by the page.
The release pins both indexes, HTML members and the full set of eligible
record fingerprints, so a controller can verify a small selected packet.
"""
from __future__ import annotations

import base64
from datetime import datetime, timezone
import gzip
import hashlib
import html
import json
from pathlib import Path
import re
import tarfile

from .. import source_review
from ..competition_export import _classify
from ..core import YEARS, url_host
from . import catalog_copies
from .common import decode, fingerprint, integer, require, seconds

VERSION = "d140.archive95.netcontrol.page.v1"
ITEM = "archive95-dataset"
NAME = "archive95_20261124.tar.gz"
URL = f"https://archive.org/download/{ITEM}/{NAME}"
METADATA = f"https://archive.org/metadata/{ITEM}"
SIZE = 2369954412
SHA1 = "cf37d8488df0b75ad4979c1569ff37aee8ecde88"
BODY = "076941010a9abc7fa247b41703f9d2cf6421b8507c344df0d5a97102197678e2"
BUILD = ("https://github.com/WumboSpasm/archive95-server/blob/"
         "9f6789d6c78db6d6cb2dee4d8c05ce67cc4f64ff/src/build.js#L337-L354")
BUILD_SHA = "e6cd02005345245c462479b9fe5b160b1b43dd109e027d6cfc155bb3073f1b6c"
INDEXES = {
    "netcontrol": ("NetControl Archived Pages", "b11e3aa695126e7b51cb7f91050f0a6a3b58b1c54b8b843a93502c10316fb401"),
    "inetcontrol": ("Internet Control Archived Pages", "c0741ca51ccaa98cb86825f262a40900ff048ffa4f9972f85f731d0fcebf840d"),
}
SOURCES = "0b7a02d50c10dbc45a2487ec2c95195d5346e985bbc1e1ca8c60e6de1c2158a2"
# All edition-level page matches before reviewing any host against B or A.
FIELDS = "b3287368582ac0a1a79007f221d01a0735dfe9fc47995385fa7816f22cadfba4"
DATE_BASIS = "Archive95 NetControl per-page archived milliseconds, UTC"
_PATH = re.compile(r"input/archives/(netcontrol|inetcontrol)/[a-zA-Z0-9_-]+(?:/[a-zA-Z0-9_-]+)?/index\.shtml")
_TITLE = re.compile(rb"<title\b[^>]*>(.*?)</title\s*>", re.I | re.S)
_ERROR = re.compile(rb"\b(?:404|403|not found|forbidden|access denied|error|server unavailable|"
                    rb"under construction|domain for sale|coming soon)\b", re.I)
_LINK = re.compile(rb"""<a\b[^>]*?\bhref\s*=\s*["']?(https?://[^\s"'<>]+)""", re.I)
# Year on explicit publication/update text can disqualify a conflicting index
# date. It cannot supply a replacement date. Ignore product codes and counts.
_LATER = re.compile(r"(?:\bsince\b|\blast\s+(?:updated|modified)\b|\bcopyright\b|©)"
                    r"\s*(?:[:;,.-]\s*)?(?:[a-z]{3,9},\s*)?"
                    r"(?:[a-z]{3,9}\.?\s+\d{1,2},?\s+)?((?:19|20)\d{2})\b", re.I)


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def receipt(metadata, inspection):
    """A public inventory recheck authenticates a retained copy, not its historical HTTP status."""
    require(isinstance(metadata, bytes) and 0 < len(metadata) <= 1024 * 1024
            and inspection["url"] == METADATA and inspection["tep"] == "metadata:" + ITEM
            and inspection["scope"] == fingerprint([catalog_copies.VER, inspection["tep"], METADATA])
            and re.fullmatch("[0-9a-f]{32}", inspection["id"])
            and inspection["state"] == "received" and inspection["code"] == 200
            and inspection["sha256"] == _sha(metadata) and inspection["bytes"] == len(metadata),
            "unbound Archive95 inventory")
    cost = inspection["cost"]
    require(cost["unknown"] is False and integer(cost["requests"], 1)
            and integer(cost["bytes"], len(metadata)) and cost["last_status"] == 200
            and seconds(inspection["at"]) > 0, "unverified Archive95 inventory request")
    doc = decode(metadata)
    entries = [f for f in doc["files"] if f.get("name") == NAME]
    require(doc["metadata"]["identifier"] == ITEM and len(entries) == 1 and not entries[0].get("private")
            and entries[0]["source"] == "original" and entries[0]["sha1"] == SHA1
            and str(entries[0]["size"]) == str(SIZE), "different Archive95 release")
    return dict(url=URL, sha256=BODY, bytes=SIZE, inventory_sha1=SHA1, inventory_sha256=_sha(metadata),
                inventory_id=inspection["id"], inventory_url=METADATA)


def _page(body, offset):
    title = _TITLE.search(body)
    # The publisher's missing SSI include appears in a known injected banner
    # (build.js lines 2130–2133). It is not the status of the archived page.
    if not title or not title[1].strip() or _ERROR.search(title[1]):
        return None
    links = {}
    for match in _LINK.finditer(body):
        try:
            hostname = url_host(match[1].decode("ascii"))
        except (ValueError, UnicodeError):
            continue
        links.setdefault(hostname, [match.start(1), _sha(match[1])])
    if not links:
        return None
    text = html.unescape(body.decode("latin1"))
    text = re.sub(r"<!--.*?-->|</?[^>]{1,1000}>", " ", text, flags=re.S)
    # The ALT text of a copyright image also belongs to the archived page.
    captions = re.findall(r"""\balt=["']([^'"]{1,400})["']""", html.unescape(body.decode("latin1")), re.I)
    latest = max((int(y) for y in _LATER.findall(" ".join([text, *captions]))), default=0)
    return dict(links=links, latest=latest, page_offset=offset, page_bytes=len(body),
                page_sha256=_sha(body), title_sha256=_sha(title[1]))


def _fields(family, raw, offset, pages):
    """Join the mapping to an actual non-error archived page with same-host navigation."""
    title, expected = INDEXES[family]
    require(_sha(raw) == expected, "different Archive95 URL index")
    index = "input/archives/" + family + ".json"
    seen = set()
    for number, entry in enumerate(json.loads(raw)):
        if not entry.get("url") or any(entry.get(k) is not False for k in ("warn", "broken", "error", "skip")):
            continue
        value = entry.get("archived")
        if type(value) is not int or not 820454400000 <= value < 1009843200000:
            continue
        archived = datetime.fromtimestamp(value // 1000, timezone.utc)
        name = "input/archives/" + family + "/" + entry["path"]
        if archived.year not in YEARS or not _PATH.fullmatch(name):
            continue
        require(name not in seen, "duplicate Archive95 mapping path")
        seen.add(name)
        page = pages.get(name)
        if not page or page["latest"] > archived.year:
            continue
        try:
            hostname = url_host(entry["url"])
        except (ValueError, UnicodeError):
            continue
        # This check never substitutes the navigation URL for the archive's
        # indexed URL, nor does it grant a date to a host in a different link.
        corroboration = page["links"].get(hostname)
        if corroboration is None:
            continue
        yield dict(family=family, source_title=title, mapping=index, mapping_offset=offset,
                   mapping_sha256=expected, array_index=number, entry_digest=fingerprint(entry),
                   member=name, row_archived_ms=value, date=archived.date().isoformat(),
                   hostname=hostname, year=archived.year, original_url=entry["url"],
                   self_link=corroboration, **{k: v for k, v in page.items() if k not in ("links", "latest")})


class _Reader:
    def __init__(self, file):
        self.source = file
        self.sha1, self.sha256 = hashlib.sha1(usedforsecurity=False), hashlib.sha256()
        self.size = 0

    def read(self, size=-1):
        block = self.source.read(size)
        self.sha1.update(block)
        self.sha256.update(block)
        self.size += len(block)
        return block


def inspect(path):
    """Read the fixed release sequentially. Never unpack paths on the host."""
    path = Path(path)
    require(path.is_file() and not path.is_symlink() and path.stat().st_size == SIZE, "unexpected archive size")
    with path.open("rb") as raw:
        source = _Reader(raw)
        pages, indexes = {}, {}
        wanted = {"input/archives/" + family + ".json" for family in INDEXES} | {"input/sources.json"}
        with gzip.GzipFile(fileobj=source, mode="rb") as gzip_file, tarfile.open(
                fileobj=gzip_file, mode="r|", bufsize=1 << 20) as archive:
            count = 0
            while member := archive.next():
                count += 1
                if count % 8192 == 0:
                    archive.members.clear()
                require(count <= 400000 and member.offset_data + member.size < 4 << 30,
                        "Archive95 container outside release bounds")
                name = member.name
                if name not in wanted and not _PATH.fullmatch(name):
                    continue
                require(member.isfile() and 0 <= member.size <= (8 << 20) and name not in indexes
                        and name not in pages, "invalid Archive95 member")
                body = archive.extractfile(member).read()
                require(len(body) == member.size, "incomplete Archive95 member")
                if name in wanted:
                    indexes[name] = (body, member.offset_data)
                else:
                    pages[name] = _page(body, member.offset_data)
            while gzip_file.read(1 << 20):
                require(gzip_file.tell() < 4 << 30, "unexpected Archive95 trailer")
        while source.read(1 << 20):
            pass
        require(source.size == SIZE and source.sha1.hexdigest() == SHA1 and source.sha256.hexdigest() == BODY,
                "original Archive95 digests changed")
    require(indexes.keys() == wanted and _sha(indexes["input/sources.json"][0]) == SOURCES,
            "incomplete Archive95 source inventory")
    sources = decode(indexes["input/sources.json"][0])
    rows = []
    for family, (title, _) in INDEXES.items():
        require(sources[family]["title"] == title and sources[family]["type"] == "Web Archive",
                "unrecognized page custodian")
        rows.extend(_fields(family, *indexes["input/archives/" + family + ".json"], pages))
    return rows


def _packet(rows, metadata, metadata_receipt, wanted):
    bound = receipt(metadata, metadata_receipt)
    fields = sorted(fingerprint(row) for row in rows)
    require(fingerprint(fields) == FIELDS and len(set(fields)) == len(fields), "unreviewed Archive95 fields")
    if wanted is not None:
        wanted = {(h, y) for h, y in wanted}
        rows = [r for r in rows if (r["hostname"], r["year"]) in wanted]
        require(wanted == {(r["hostname"], r["year"]) for r in rows}, "missing authenticated Archive95 selection")
    require(rows, "empty Archive95 selection")
    proof = dict(recipe=VERSION, source=URL, sha256=BODY, fields=FIELDS, rows=rows)
    lookup = {k: metadata_receipt[k] for k in ("url", "tep", "scope", "id", "code", "state", "sha256",
                                               "bytes", "at", "cost")}
    cert = dict(fields=fields, metadata=base64.b64encode(metadata).decode("ascii"),
                lookup=lookup, receipt=bound, selection=fingerprint(proof))
    return proof, cert


def extract(path, metadata, metadata_receipt, *, wanted=None):
    """Verify the whole retained archive and isolate the requested exact keys."""
    receipt(metadata, metadata_receipt)
    return _packet(inspect(path), metadata, metadata_receipt, wanted)


def _check(proof, certificate, supplied):
    require(set(certificate) == {"fields", "metadata", "lookup", "receipt", "selection"}
            and set(proof) == {"recipe", "source", "sha256", "fields", "rows"}
            and proof["recipe"] == VERSION and proof["source"] == URL and proof["sha256"] == BODY
            and certificate["selection"] == fingerprint(proof)
            and 0 < len(certificate["metadata"]) <= 2 * 1024 * 1024,
            "different Archive95 proof")
    metadata = base64.b64decode(certificate["metadata"], validate=True)
    require(receipt(metadata, certificate["lookup"]) == certificate["receipt"] == supplied,
            "different Archive95 inventory receipt")
    authorized = certificate["fields"]
    require(isinstance(authorized, list) and fingerprint(authorized) == FIELDS == proof["fields"]
            and isinstance(proof["rows"], list) and 0 < len(proof["rows"]) <= len(authorized),
            "unreviewed Archive95 record set")
    allowed = set(authorized)
    for row in proof["rows"]:
        key = fingerprint(row)
        require(key in allowed, "unreviewed or repeated Archive95 page")
        allowed.remove(key)


def decisions(proof, certificate, *, task, receipt, reviewer, context, location):
    """Run the ordinary archive-record reviewer without asserting an HTTP status."""
    _check(proof, certificate, receipt)
    require(task["source_url"] == URL and task["format"] == "tar" and task["origin_family"] == "archive95-directory"
            and task["input"] == dict(sha256=BODY, bytes=SIZE) and task["source_id"] and reviewer and location,
            "unbound Archive95 review")
    for field in proof["rows"]:
        number, url, name = field["array_index"], field["original_url"], field["member"]
        when = datetime.fromtimestamp(field["row_archived_ms"] // 1000, timezone.utc)
        require(url_host(url) == field["hostname"] and when.year == field["year"] and when.year in YEARS
                and when.date().isoformat() == field["date"] and _PATH.fullmatch(name)
                and INDEXES[field["family"]][1] == field["mapping_sha256"],
                "inconsistent Archive95 entry")
        where = f"{field['mapping']}#/{number}"
        witness = dict(**field, entry_location=where, listing="Archive95 archived original website",
                       date_basis=DATE_BASIS, date_reader=BUILD, date_reader_sha256=BUILD_SHA,
                       source_inventory="input/sources.json", source_inventory_sha256=SOURCES,
                       release_sha1=SHA1, release_sha256=BODY, metadata_receipt=receipt["inventory_id"])
        rule = dict(id=VERSION, profile="custodian_record", record_kind=VERSION, statuses=[None],
                    source_url=URL, input_sha256=BODY, date_locator=where + "/archived",
                    year_semantics=DATE_BASIS, date_semantics=DATE_BASIS, reviewer=reviewer,
                    reason="Archive95 archived page, exact URL index, per-page date and same-host navigation")
        record = dict(kind=VERSION, hostname=field["hostname"], observed_year=when.year,
                      original_url=url, record_locator=where, position=[number, field["page_offset"]],
                      source_sha256=BODY, date_semantics=DATE_BASIS, year_evidence_for_target=True,
                      crawl_date=field["date"], date_precision="day")
        result = source_review._decision({**task, "format": "observations"}, record, number + 1,
                                         context, [rule], location, receipt, fingerprint(task))
        if result:
            result["evidence"]["witness"] = witness
            result["evidence_id"] = fingerprint(dict(review=result["evidence_id"], witness=witness))
            if _classify(result, context.binding["id"], context, policy_sha256=context.policy_sha256) == ("main", None):
                yield result
