"""Retained published website directories with version-specific field and date rules.

Read authentic Debian package indexes, Debian archives and the original 1997
Yellow Pages CD locally. Publish only exact directory fields, their location
and their version witnesses. Never date a site from a package timestamp, a
registry event, or the age of its current custodian.
"""
from __future__ import annotations

import base64
from dataclasses import dataclass
from datetime import date
from email.utils import parsedate_to_datetime
import gzip
import hashlib
import html
import io
from pathlib import Path
import re
import tarfile

from .. import source_review
from ..competition_export import _classify
from ..core import YEARS, url_host
from ..media_reader import ISOReader
from .common import decode, fingerprint, integer, require

VERSION = "d140.published.directories.v1"
DEBIAN = "https://archive.debian.org/debian/"
RIDER_TITLE = "New Riders' Official World Wide Web Yellow Pages, 1997 Edition"
AUTHORITIES = {"bookmarks": "Debian Project, Debian Bookmark Collection",
               "doc-iana": "IANA directory of registration service websites",
               "WWWYP": "New Riders Publishing, Official World Wide Web Yellow Pages"}
DATE_BASES = {"bookmarks": "Dated release of this exact version of the Debian Bookmark Collection",
              "doc-iana": "Page Updated on the same IANA page as the registration service website",
              "WWWYP": "Directory edition stated in the publisher's README and welcome page title"}


@dataclass(frozen=True)
class Edition:
    series: str
    version: str
    url: str
    size: int
    sha256: str
    retained: str
    inventory_url: str
    inventory_sha256: str
    fields: str


# Fixed complete carrier, retained transfer record, publisher inventory and all
# eligible rows before baseline comparison. No candidate list is an input.
EDITIONS = (
    Edition("bookmarks", "0.5-1", DEBIAN + "dists/slink/main/binary-i386/web/bookmarks_0.5-1.deb", 29688,
            "a5260b3fe27c9ab16b5af8aab22e09a3b48244bf6d25b6a1b7881c5a1a059e71",
            "56720de7d94740df816e1b64eb3906132e56312cb1610cfdf0361b084e286bcb",
            DEBIAN + "dists/slink/main/binary-i386/Packages.gz",
            "2704d1b46141e8b2539f9a19132b76690c80152f61e43b13b9b17e78fe766558",
            "9dbf9f02f70bedfeb91437a83285a1390e946ece23f448f081c29eb87d91be6b"),
    Edition("bookmarks", "0.10", DEBIAN + "dists/potato/main/binary-all/web/bookmarks_0.10.deb", 35216,
            "c0df7dd005bff999aff85f4f13b2618c9667fe35853348e30e7b9e9009fc1574",
            "796acc3fc830d63aba5762da41bc98734fcb94fb76346c3a15dbcd9f9a3cbf2f",
            DEBIAN + "dists/potato/main/binary-i386/Packages.gz",
            "3948939e004c017be1d25f476854225591dc3327e05ee6e448921ab7132cf95a",
            "4872a4221669e5fea2f8791a5965aeea855df744159a506f1fe1ea61240a3859"),
    Edition("bookmarks", "0.16", DEBIAN + "pool/main/b/bookmarks/bookmarks_0.16_all.deb", 157362,
            "908ac970027ec2095e86f6d1ea8429f985961dc3a6d870b64bb795c5e1981fc0",
            "e3cffd4626b6cd02d135d468cc88fad9af1eb37d7924708fb10a43674bbbeb38",
            DEBIAN + "dists/woody/main/binary-i386/Packages.gz",
            "06c9f849cd8e5b92ab64a19d5414f1c7c57b6ea79b61fabf9dd5833257cf8ab8",
            "503bd7e19ffcd79e2f48d3068e5261aa0ff2c7078c49ee1c1a82f78ab18e1497"),
    Edition("doc-iana", "2001.08-1", DEBIAN + "pool/main/d/doc-iana/doc-iana_2001.08-1_all.deb", 1736876,
            "f6b5bb4713613fa41042c5c03b80678e3d4d7583225aca6108fecf8af8160aa7",
            "8d516fc5ee183db5517047125560b46863e022f2dd45c9f87c1d184619a6ce9d",
            DEBIAN + "dists/woody/main/binary-i386/Packages.gz",
            "06c9f849cd8e5b92ab64a19d5414f1c7c57b6ea79b61fabf9dd5833257cf8ab8",
            "aaf0b1909de5afffac274b756d7c39e8160b2f2979106f513614598aed188af9"),
    Edition("WWWYP", "1997", "https://archive.org/download/WWWYP/WWWYP.iso", 18589696,
            "a0185934474584f2970a20c16fd1af5c30072b2afb956978cf90d88145be6f89",
            "e04a36b1152ad3939fa6c8c3dc4bde0d7db1de87f9a37a48af3f3af9cf747c4b",
            "https://archive.org/metadata/WWWYP",
            "1fc9497dbef40b002ee3be17bc1f1cf25853ad5ab7d5cd08d6ef5042fdeaf5ef",
            "29110f733e63868c5b0c90d2334b80b35003187cc114479faa117b8dca686f33"),
)


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _edition(url):
    ed = next((item for item in EDITIONS if item.url == url), None)
    require(ed is not None, "unapproved published directory")
    return ed


def validate_receipt(value):
    require(isinstance(value, dict), "missing directory custody")
    ed = _edition(value.get("url"))
    expected = dict(url=ed.url, bytes=ed.size, sha256=ed.sha256, retained_sha256=ed.retained,
                    inventory_url=ed.inventory_url, inventory_sha256=ed.inventory_sha256)
    require(value == expected and integer(value["bytes"], 1), "different published directory receipt")
    return expected


def receipt(metadata):
    """Validate a retained public transfer record without inventing an HTTP status."""
    require(isinstance(metadata, bytes) and 0 < len(metadata) <= 4096, "missing directory receipt")
    item = decode(metadata)
    ed = _edition(item["url"])
    if ed.series == "WWWYP":
        require(item["start"] == 0 and item["end"] == ed.size - 1 and item["carrier_bytes"] == ed.size,
                "incomplete CD")
        size = item["bytes"]
    else:
        require(item["final"] == ed.url and item["title"] == ed.series and item["version"] == ed.version
                and item["index_url"] == ed.inventory_url and item["index_sha256"] == ed.inventory_sha256,
                "different package version")
        size = item["size"]
    return validate_receipt(dict(url=ed.url, sha256=item["sha256"], bytes=size, retained_sha256=_sha(metadata),
                                 inventory_url=ed.inventory_url, inventory_sha256=ed.inventory_sha256))


def _contents(path, metadata, inventory):
    ed = _edition(receipt(metadata)["url"])
    path = Path(path)
    require(path.is_file() and not path.is_symlink() and path.stat().st_size == ed.size,
            "different directory size")
    with path.open("rb") as source:
        data = source.read(ed.size + 1)
    require(_sha(data) == ed.sha256 and isinstance(inventory, bytes) and _sha(inventory) == ed.inventory_sha256,
            "different directory or publisher inventory")
    meta = decode(metadata)
    if ed.series == "WWWYP":
        obj = decode(inventory)
        entries = [r for r in obj["files"] if r.get("name") == "WWWYP.iso"]
        require(obj["metadata"]["identifier"] == "WWWYP" and obj["metadata"]["date"] == "1997"
                and len(entries) == 1 and entries[0]["source"] == "original" and not entries[0].get("private")
                and int(entries[0]["size"]) == ed.size
                and entries[0]["sha1"] == meta["carrier_sha1"] == hashlib.sha1(data, usedforsecurity=False).hexdigest(),
                "unverified publisher CD inventory")
    else:
        # Reproduce the checksum in the historical Debian index in addition
        # to checking the pinned full-volume SHA-256.
        checksum = hashlib.md5(data, usedforsecurity=False).hexdigest()
        require(checksum == meta["md5"], "Debian package checksum mismatch")
        expected = {f"Package: {ed.series}", f"Version: {ed.version}", f"Size: {ed.size}",
                    f"Filename: {ed.url.removeprefix(DEBIAN)}", f"MD5sum: {checksum}"}
        with gzip.open(io.BytesIO(inventory), "rb") as source:
            raw = source.read(32 << 20)
            require(not source.read(1), "oversize Debian inventory")
        require(sum(expected <= set(row.decode("latin1").splitlines()) for row in raw.split(b"\n\n")
                    if row.startswith(f"Package: {ed.series}\n".encode())) == 1, "missing Debian index entry")
    return ed, data


def _deb(data, ed):
    """Read the original ar headers and member offsets, without executing scripts."""
    require(data.startswith(b"!<arch>\n"), "wrong Debian container")
    offset, parts = 8, {}
    while offset < len(data):
        head = data[offset:offset + 60]
        name = head[:16].decode("ascii").strip().rstrip("/")
        length = int(head[48:58])
        offset += 60
        require(len(head) == 60 and head[58:] == b"\x60\n" and 0 < length <= len(data) - offset
                and name not in parts, "invalid Debian archive member")
        parts[name] = (offset, data[offset:offset + length])
        offset += length + length % 2
    require(parts["debian-binary"][1] == b"2.0\n", "invalid Debian format")
    control = f"Package: {ed.series}\nVersion: {ed.version}\n".encode()
    with tarfile.open(fileobj=io.BytesIO(parts["control.tar.gz"][1]), mode="r:gz") as arc:
        files = [m for m in arc if m.name in ("control", "./control")]
        require(len(files) == 1 and files[0].isfile() and files[0].size <= 65536
                and arc.extractfile(files[0]).read().startswith(control), "unbound package identity")
    base, stream = parts["data.tar.gz"]
    members = {}
    with tarfile.open(fileobj=io.BytesIO(stream), mode="r|gz") as arc:
        for m in arc:
            if not m.isfile():
                continue
            name = m.name.removeprefix("./")
            if not (re.fullmatch(r"usr/share/bookmarks/[\w./+-]+\.html", name)
                    or re.fullmatch(r"usr/(?:share/)?doc/bookmarks/changelog(?:\.Debian)?\.gz", name)
                    or re.fullmatch(r"usr/share/doc/doc-iana/root-whois/[a-z]{2,6}\.htm", name)):
                continue
            require(m.size <= 1 << 20 and name not in members and ".." not in name.split("/"),
                    "invalid directory package member")
            body = arc.extractfile(m).read()
            members[name] = (body, dict(member=m.name, member_sha256=_sha(body), member_bytes=len(body),
                                        container="data.tar.gz", container_offset=base, member_data_offset=m.offset_data))
    return members


_LINK = re.compile(rb"""<a\s+href\s*=\s*["'](https?://[^\s"'<>]+)["'][^>]*>(.{1,1024}?)</a>""", re.I | re.S)
_TAG = re.compile(rb"<[^>]{1,512}>")


def _clean(raw):
    return html.unescape(_TAG.sub(b"", raw).decode("latin1")).strip()


def _entry(body, binding, match, title, issued, *, offset=None):
    raw = match[1].decode("latin1")
    url = html.unescape(raw)
    if not title.strip() or url.count("://") != 1 or "\\" in url or "@" in url or not url.isascii():
        return None
    try:
        hostname = url_host(url)
    except ValueError:
        return None
    pos = match.start(1)
    require(body[pos:pos + len(match[1])] == match[1], "different directory field")
    return dict(**binding, **issued, year=int(issued["date"][:4]), hostname=hostname,
                original_url=url, raw_reference=raw, field_sha256=_sha(match[1]),
                line=body.count(b"\n", 0, pos) + 1, byte_offset=pos,
                title_sha256=_sha(title.encode("utf-8")), heading_offset=offset if offset is not None else match.start())


def _bookmarks(members, ed):
    logs = [v for n, v in members.items() if "/doc/bookmarks/changelog" in n]
    require(len(logs) == 1, "missing Debian directory changelog")
    data, ref = logs[0]
    log = gzip.decompress(data)
    first = log.splitlines()[0]
    require(first.startswith(f"bookmarks ({ed.version}) ".encode()), "different Debian directory version")
    # Read only the signature of the first, version-matched release stanza.
    signature = re.search(rb"(?m)^ -- [^\n]+?>[ \t]+([^\n]+)$", log)
    require(signature and b"\nbookmarks (" not in log[:signature.start()], "missing Debian publication date")
    when = parsedate_to_datetime(signature[1].decode("ascii"))
    require(when.tzinfo and when.year in YEARS, "unsupported Debian publication year")
    line = log.count(b"\n", 0, signature.start(1)) + 1
    issued = dict(date=when.date().isoformat(), date_text=signature[1].decode("ascii"),
                  date_locator=f"data.tar.gz!{ref['member']}!gunzip:L1,L{line}",
                  date_sha256=_sha(log), date_member_sha256=ref["member_sha256"])
    index = members["usr/share/bookmarks/index.html"][0]
    require(re.search(rb"Debian (?:GNU/Linux )?bookmarks? collection", index, re.I), "unrelated bookmark catalog")
    begin, stop = b"<!-- START-OF-LIST -->", b"<!-- END-OF-LIST -->"
    for path, (body, binding) in sorted(members.items()):
        if not path.startswith("usr/share/bookmarks/") or path.endswith("/index.html"):
            continue
        # Use the editorial topic pages, not the generated Netscape/Lynx
        # views or stale per-file revision comments.
        if body.count(begin) != 1 or body.count(stop) != 1:
            continue
        lo, hi = body.index(begin) + len(begin), body.index(stop)
        for match in _LINK.finditer(body, lo, hi):
            if not re.search(rb"(?i)<dt>\s*$", body[max(lo, match.start() - 32):match.start()]):
                continue
            row = _entry(body, binding, match, _clean(match[2]), issued)
            if row:
                yield row


_MONTHS = "january february march april may june july august september october november december".split()
_UPDATED = re.compile(rb"Page Updated\s+(\d{1,2})-([a-zA-Z]+)-(\d{2}|\d{4})(?=[< \r\n])", re.I)
_SERVICE = re.compile(rb"URL for registration services</u>:</b>(?:&nbsp;|\s)*", re.I)


def _iana(members):
    for path, (body, binding) in sorted(members.items()):
        # This exact field is a website listing. The delegated TLD, name
        # servers, registration dates and contact addresses supply no hosts.
        title = re.search(rb"<title>\s*IANA\s*\|\s*([^<]+)</title>", body, re.I)
        updated, labels = list(_UPDATED.finditer(body)), list(_SERVICE.finditer(body))
        if not title or len(updated) != 1 or len(labels) != 1:
            continue
        stamp, label = updated[0], labels[0]
        link = _LINK.match(body, label.end())
        if not link or _clean(link[2]) != html.unescape(link[1].decode("latin1")):
            continue
        yy = int(stamp[3])
        if len(stamp[3]) == 2:
            yy += 2000 if yy <= 1 else 1900
        if yy not in YEARS:
            continue
        try:
            day = date(yy, _MONTHS.index(stamp[2].decode().lower()) + 1, int(stamp[1]))
        except ValueError:
            continue
        issued = dict(date=day.isoformat(), date_text=stamp[0].decode(), date_sha256=binding["member_sha256"],
                      date_locator=f"data.tar.gz!{binding['member']}:byte:{stamp.start()}")
        row = _entry(body, binding, link, _clean(title[1]), issued, offset=label.start())
        if row:
            yield row


_HEADING = re.compile(rb'<FONT SIZE="4" COLOR="#FF0000"><B>(.{1,512}?)</B><A ID="(I\d+)" NAME="\2"></A>', re.I)


def _yellow(body):
    disc = ISOReader(io.BytesIO(body))
    disc.list_dir("/")
    directory = disc.list_dir("/WWWYP")
    require(not disc.issues, "ambiguous publisher CD directory")

    def member(path):
        raw = disc.records[path]
        start, size = disc._extent(raw, 1 << 20)
        data = body[start:start + size]
        return data, dict(member=path, member_sha256=_sha(data), member_bytes=size,
                          member_data_offset=start, container="iso9660")

    readme, one = member("/README.TXT;1")
    welcome, two = member("/WWWYP/WELCOME.HTM;1")
    title = RIDER_TITLE.encode("ascii")
    require(readme.splitlines()[0].startswith(b"Welcome to the online portion of " + title + b".")
            and b"<TITLE>" + title + b"</TITLE>" in welcome.splitlines()[2], "inconsistent CD edition")
    issued = dict(date="1997", date_text=RIDER_TITLE, date_locator="/README.TXT;1:L1 + /WWWYP/WELCOME.HTM;1:L3",
                  date_sha256=fingerprint([one, two]), date_markers=[one, two])
    for entry in directory:
        path = entry["member_path"]
        if entry["is_dir"] or not path.endswith(".HTM;1"):
            continue
        text, binding = member(path)
        for match in _LINK.finditer(text):
            # A numbered site card has a title before its centered link.
            # Plain chapter prose, the book index and running pages are out.
            lo = max(0, match.start() - 1000)
            heading = list(_HEADING.finditer(text, lo, match.start()))
            if not heading:
                continue
            item = heading[-1]
            between = text[item.end():match.start()]
            if (b"<HR" in between or b"HREF=" in between or not re.search(rb"<CENTER>(?:<B>)?$", between)
                    or _clean(between)):
                continue
            end = text.find(b"</CENTER>", match.end(), match.end() + 256)
            if end < 0:
                continue
            # If the hyperlink and its own visible address disagree, adjacent
            # material outside the anchor cannot supply the missing characters.
            printed = _clean(match[2])
            if printed != html.unescape(match[1].decode("latin1")):
                continue
            row = _entry(text, binding, match, _clean(item[1]), issued, offset=item.start())
            if row:
                yield dict(row, heading_id=item[2].decode())


def inspect(path, metadata, *, inventory):
    """Verify the publisher's index and parse the original locally."""
    ed, body = _contents(path, metadata, inventory)
    if ed.series == "WWWYP":
        return list(_yellow(body))
    members = _deb(body, ed)
    return list(_iana(members) if ed.series == "doc-iana" else _bookmarks(members, ed))


def extract(path, metadata, *, inventory, wanted=None):
    """Authenticate a retained volume and select exact keys for the private controller."""
    bound = receipt(metadata)
    ed = _edition(bound["url"])
    rows = inspect(path, metadata, inventory=inventory)
    fields = sorted(map(fingerprint, rows))
    require(fingerprint(fields) == ed.fields and len(set(fields)) == len(fields),
            "unreviewed published directory fields")
    if wanted is not None:
        selected = {(h, y) for h, y in wanted}
        rows = [r for r in rows if (r["hostname"], r["year"]) in selected]
        require(selected == {(r["hostname"], r["year"]) for r in rows}, "missing published directory entry")
    require(rows, "empty directory selection")
    proof = dict(recipe=VERSION, source=ed.url, sha256=ed.sha256, fields=ed.fields, rows=rows)
    return proof, dict(fields=fields, metadata=base64.b64encode(metadata).decode("ascii"),
                       receipt=bound, selection=fingerprint(proof))


def _check(proof, certificate, supplied):
    ed = _edition(validate_receipt(supplied)["url"])
    require(set(certificate) == {"fields", "metadata", "receipt", "selection"}
            and set(proof) == {"recipe", "source", "sha256", "fields", "rows"}
            and proof["recipe"] == VERSION and proof["source"] == ed.url and proof["sha256"] == ed.sha256
            and certificate["selection"] == fingerprint(proof)
            and 0 < len(certificate["metadata"]) <= 8192, "different published directory proof")
    meta = base64.b64decode(certificate["metadata"], validate=True)
    require(receipt(meta) == certificate["receipt"] == supplied, "different published directory custody")
    fields = certificate["fields"]
    require(isinstance(fields, list) and fingerprint(fields) == ed.fields == proof["fields"]
            and isinstance(proof["rows"], list) and 0 < len(proof["rows"]) <= len(fields),
            "unreviewed published directory set")
    approved = set(fields)
    for row in proof["rows"]:
        key = fingerprint(row)
        require(key in approved, "unknown or repeated published directory field")
        approved.remove(key)
    return ed


def decisions(proof, certificate, *, task, receipt, reviewer, context, location):
    """Recheck the field, date and raw spelling under the ordinary directory reviewer."""
    ed = _check(proof, certificate, receipt)
    require(task["source_url"] == ed.url and task["format"] == "archive"
            and task["origin_family"] == "published-directories" and task["source_id"]
            and task["input"] == dict(sha256=ed.sha256, bytes=ed.size)
            and reviewer and location == "sha256:" + ed.sha256, "unbound directory review")
    authority, basis = AUTHORITIES[ed.series], DATE_BASES[ed.series]
    task_id = fingerprint(task)
    for field in proof["rows"]:
        url, line, offset = field["original_url"], field["line"], field["byte_offset"]
        host, year, raw = field["hostname"], field["year"], field["raw_reference"]
        require(html.unescape(raw) == url and url_host(url) == host and _sha(raw.encode("latin1")) == field["field_sha256"]
                and year in YEARS and int(field["date"][:4]) == year, "inconsistent published entry")
        locator = f"{field['container']}!{field['member']}:line:{line}:byte:{offset}"
        position = ["byte", offset]
        record = dict(kind="html_reference", hostname=host, original_url=url, raw_reference=raw,
                      reference_role="navigation", tag="a", attribute="href", position=position,
                      source_sha256=ed.sha256, locator=locator, year_evidence_for_target=False)
        selector = source_review.directory_entry_selector(record)
        rule = dict(id=VERSION, profile="reviewed_directory", source_id=task["source_id"],
                    source_authority=authority, source_format=task["format"], source_url=ed.url,
                    origin_family=task["origin_family"], input_sha256=ed.sha256, edition_sha256=ed.sha256,
                    edition_year=year, date_locator=field["date_locator"], year_semantics=basis,
                    date_semantics="reviewed_directory_edition", reviewer=reviewer,
                    entry_relation="listed_website_entry", entry_selectors=[selector],
                    reason="A named website field in the publisher's dated directory.")
        result = source_review._decision(task, record, line, context, [source_review._prepared_rule(task, rule)],
                                         location, receipt, task_id)
        if result is None:
            continue
        require(result["evidence_type"] == "historical_directory" and result["year"] == year,
                "different published directory decision")
        witness = dict(field, recipe=VERSION, source_authority=authority, date_basis=basis,
                       source_url=ed.url, source_file=ed.url.rsplit("/", 1)[1], publication=ed.series,
                       publication_date=field["date"], version=ed.version, entry_location=locator,
                       edition_sha256=ed.sha256, retained_sha256=ed.retained, approved_fields=ed.fields,
                       inventory_url=ed.inventory_url, inventory_sha256=ed.inventory_sha256)
        result["initial_observation"] = result.pop("evidence")
        result["record_locator"] = dict(locator=locator, line=line, position=position, entry_location=locator)
        result["evidence"] = dict(kind="listed_website_entry", year_evidence_for_target=True, hostname=host,
                                  observed_year=year, selector=selector, source_authority=authority,
                                  date_locator=field["date_locator"], year_semantics=basis, witness=witness)
        result["evidence_id"] = fingerprint(dict(review=result["evidence_id"], witness=witness))
        if _classify(result, context.binding["id"], context, policy_sha256=context.policy_sha256) == ("main", None):
            yield result
