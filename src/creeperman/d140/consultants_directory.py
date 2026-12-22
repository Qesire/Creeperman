"""Deterministic field review for the Linux Consultants HOWTO industry directory.

The dated listing is an editorial web directory entry. It does not assert a
crawl, an HTTP response, or an opening date. Only the URL of the numbered
consultant record is selected. The TOC, the submission template and references
in descriptions never supply a website. Private contact fields stay local.
"""
from __future__ import annotations

import base64
from dataclasses import dataclass
import hashlib
from pathlib import Path
import re
import tarfile

from .. import source_review
from ..competition_export import _classify
from ..core import url_host
from .common import decode, fingerprint, integer, require

VERSION = "d140.consultants.directory.v1"
MEMBER = "usr/doc/Linux-HOWTOs/Consultants-HOWTO"
TITLE = "Linux Consultants HOWTO"
DATE_BASIS = "Publication date printed on line 3 of this exact Linux Consultants HOWTO edition"
_HEAD = re.compile(rb"  ([1-9]\d*\.[1-9]\d*)\.  (\S.*)")
_LINKS = re.compile(rb"https?://[^,\s]+(?:, +https?://[^,\s]+)*", re.I)


@dataclass(frozen=True)
class Edition:
    release: str
    size: int
    sha256: str
    retained: str
    offset: int
    length: int
    member: str
    dateline: str
    date: str
    fields: str

    @property
    def url(self):
        return f"https://mirrors.slackware.com/slackware/slackware-{self.release}/slakware/f1/howto.tgz"

    @property
    def resolved(self):
        return self.url.replace("mirrors.slackware.com", "mirror-hk.koddos.net")

    @property
    def company(self):
        return self.release == "7.0"


# Whole tgz, original retained public transfer record, decompressed tar member
# and pre-selection field set. The last digest is independent of both B and A.
EDITIONS = (
    Edition("3.6", 2671234, "b87cd8d7a7b440b4e319ec432deaa81c065f410d683c94dd5120c5f27fd77283",
            "3f7c97eba4fae3774d8c2829719fe842b598250965459fe3f83b8202c10e6ba3",
            1106432, 389171, "9a5fba8b4916f77053f4897e43a3f894c6aee35a73f9794f483a4ff0f682b340",
            "v9.0, 2 October 1998", "1998-10-02",
            "6dbc3762732a1e7d256e8b9ea2854957746ef23ce117e71b0a086d8012ff27e1"),
    Edition("4.0", 2943776, "8ca1aadd33ded0248f7d68967a45e9c83e48d32cbf2672fe0b3cf49f95d70e9d",
            "bf8e719056a5b6fd4c74bb19dd5953512fb7769ab69a16b4fcc18e9bb1688d28",
            1125376, 424144, "b5a395a022b0d314199bad3976ae772d54197188638b278e800bc7baed018d3c",
            "v9.40, 8 November 1998", "1998-11-08",
            "3e62b00d636af47ad1ae65391c4d982a761f085be1623092e7a7aaa32235036b"),
    Edition("7.0", 3154480, "39b4f50ff4561d2b8c840673c82a28a8e58bb0bebfe25fa77343b47ef15f0659",
            "e52703abe59ee3ec5291eed35f51e32e91ade1a9c10fd1b10da046eb0c1d1d2d",
            1348608, 551394, "0c272bd2e65759dda69ef37b9ac111c3ea408b7cb2de1ba849e22dc45395e3a1",
            "v9.46, 12 September 1999", "1999-09-12",
            "d156f9b19e4de74ca7fabad4778bbcecb8e58181c336e582e33ca77dedea9bf6"),
)


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _edition(url):
    found = next((ed for ed in EDITIONS if ed.url == url), None)
    require(found is not None, "unapproved Consultants directory edition")
    return found


def validate_receipt(value):
    """No HTTP status is inferred from the existence of this retained file."""
    require(isinstance(value, dict), "missing Consultants receipt")
    ed = _edition(value.get("url"))
    expected = dict(url=ed.url, sha256=ed.sha256, bytes=ed.size, resolved_url=ed.resolved,
                    retained_sha256=ed.retained)
    require(value == expected and integer(value["bytes"], 1), "different Consultants receipt")
    return expected


def receipt(metadata):
    require(isinstance(metadata, bytes) and 0 < len(metadata) <= 4096,
            "missing retained Consultants transfer record")
    raw = decode(metadata)
    return validate_receipt(dict(url=raw["url"], sha256=raw["sha256"], bytes=raw["length"],
                                 resolved_url=raw["resolved_url"], retained_sha256=_sha(metadata)))


def _fields(body, ed):
    """Use one-based physical lines and zero-based bytes within the raw member."""
    lines = body.split(b"\n")
    marker = (b"  1.  Consultant Listings" if ed.company else b"  2.  Copyright Information")
    authority = (b"  This document is also completely indexed, databased and searchable at" if ed.company else
                 b"  The Linux Consultants HOWTO is supported by Red Hat Software.  This")
    require(len(lines) >= 8 and lines[0].strip() == TITLE.encode() and lines[2].strip() == ed.dateline.encode()
            and b"This document contains a listing of companies providing commercial" in lines[4]
            and lines[5].strip().startswith(b"Linux related support.") and lines.count(marker) == 1
            and authority in lines[:lines.index(marker)], "unbound Consultants date or directory")
    start, authority_line = lines.index(marker), lines.index(authority) + 1
    field = b"     Company URL:" if ed.company else b"     URL:"
    siblings = ((b"     Consulting Specialties:", b"     Primary Contact:") if ed.company else
                (b"     EMail:", b"     Contact:", b"     Last modified:"))
    offsets = [0]
    for line in lines:
        offsets.append(offsets[-1] + len(line) + 1)
    heads = [i for i in range(start, len(lines)) if _HEAD.fullmatch(lines[i])]
    seen = set()
    for first, end in zip(heads, heads[1:] + [len(lines)]):
        number, name = _HEAD.fullmatch(lines[first]).groups()
        require(number not in seen, "duplicate Consultants heading")
        seen.add(number)
        if ed.company and not re.fullmatch(rb"Consultant ID: .+?, .+", name):
            continue
        segment = lines[first:end]
        if segment.count(field) != 1 or any(s not in segment for s in siblings):
            continue
        label = first + segment.index(field)
        if label + 1 >= end or not lines[label + 1].startswith(b"        "):
            continue
        value = lines[label + 1].strip()
        if not _LINKS.fullmatch(value):
            continue
        # Several 1998 cards list two explicit URLs. Neither the presence of
        # another name nor a doubled scheme authorizes a spelling correction.
        for link in re.finditer(rb"(?:^|, +)(https?://[^,\s]+)", value, re.I):
            token = link[1]
            if token.count(b"://") != 1 or b"\\" in token or b"@" in token:
                continue
            try:
                url = token.decode("ascii")
                hostname = url_host(url)
            except (UnicodeError, ValueError):
                continue
            offset = offsets[label + 1] + lines[label + 1].index(value) + link.start(1)
            require(body[offset:offset + len(token)] == token, "Consultants byte mismatch")
            yield dict(year=int(ed.date[:4]), hostname=hostname, original_url=url, entry=number.decode(),
                       entry_line=first + 1, entry_sha256=_sha(lines[first]), label=field.strip().decode(),
                       label_line=label + 1, line=label + 2, byte_offset=offset, field_sha256=_sha(token),
                       publication_date=ed.date, date_line=3, date_text=ed.dateline,
                       authority_line=authority_line, member=MEMBER, member_sha256=ed.member,
                       member_data_offset=ed.offset, member_bytes=ed.length)


def inspect(path, metadata):
    """Authenticate the original volume before parsing. Do not extract files to disk."""
    ed = _edition(receipt(metadata)["url"])
    path = Path(path)
    require(path.is_file() and not path.is_symlink() and path.stat().st_size == ed.size,
            "unexpected Consultants archive size")
    with path.open("rb") as source:
        require(_sha(source.read(ed.size + 1)) == ed.sha256, "different Consultants archive")
        source.seek(0)
        with tarfile.open(fileobj=source, mode="r|gz") as archive:
            body = None
            for entry in archive:
                if entry.name != MEMBER:
                    continue
                require(body is None and entry.isfile() and entry.offset_data == ed.offset
                        and entry.size == ed.length, "different Consultants member")
                body = archive.extractfile(entry).read()
                require(_sha(body) == ed.member, "different Consultants content")
    require(body is not None, "missing Consultants directory")
    return list(_fields(body, ed))


def extract(path, metadata, *, wanted=None):
    """Return a small proof and certificate after checking the original tgz and member."""
    bound = receipt(metadata)
    ed = _edition(bound["url"])
    rows = inspect(path, metadata)
    fields = sorted(map(fingerprint, rows))
    require(fingerprint(fields) == ed.fields and len(set(fields)) == len(fields),
            "unreviewed Consultants field set")
    if wanted is not None:
        selected = {(h, y) for h, y in wanted}
        rows = [r for r in rows if (r["hostname"], r["year"]) in selected]
        require(selected == {(r["hostname"], r["year"]) for r in rows}, "missing Consultants selection")
    require(rows, "empty Consultants selection")
    proof = dict(recipe=VERSION, source=ed.url, sha256=ed.sha256, fields=ed.fields, rows=rows)
    return proof, dict(fields=fields, metadata=base64.b64encode(metadata).decode("ascii"),
                       receipt=bound, selection=fingerprint(proof))


def _check(proof, certificate, supplied):
    ed = _edition(validate_receipt(supplied)["url"])
    require(set(certificate) == {"fields", "metadata", "receipt", "selection"}
            and set(proof) == {"recipe", "source", "sha256", "fields", "rows"}
            and proof["recipe"] == VERSION and proof["source"] == ed.url and proof["sha256"] == ed.sha256
            and certificate["selection"] == fingerprint(proof)
            and 0 < len(certificate["metadata"]) <= 8192, "different Consultants proof")
    metadata = base64.b64decode(certificate["metadata"], validate=True)
    require(receipt(metadata) == certificate["receipt"] == supplied, "different Consultants custody")
    fields = certificate["fields"]
    require(isinstance(fields, list) and fingerprint(fields) == ed.fields == proof["fields"]
            and isinstance(proof["rows"], list) and 0 < len(proof["rows"]) <= len(fields),
            "unreviewed Consultants records")
    approved = set(fields)
    for row in proof["rows"]:
        key = fingerprint(row)
        require(key in approved, "unreviewed or repeated Consultants field")
        approved.remove(key)
    return ed


def decisions(proof, certificate, *, task, receipt, reviewer, context, location):
    """Only signed-off field fingerprints can produce an exact directory selector."""
    ed = _check(proof, certificate, receipt)
    require(task["source_url"] == ed.url and task["format"] == "tar"
            and task["origin_family"] == "consultants-directory" and task["source_id"]
            and task["input"] == dict(sha256=ed.sha256, bytes=ed.size)
            and reviewer and location == "sha256:" + ed.sha256, "unbound Consultants review")
    authority = ("LinuxPorts, Linux Consultants HOWTO industry directory" if ed.company else
                 "Linux Consultants HOWTO industry directory supported by Red Hat Software")
    task_id = fingerprint(task)
    for field in proof["rows"]:
        url, line, offset = field["original_url"], field["line"], field["byte_offset"]
        host, year = field["hostname"], int(ed.date[:4])
        require(url_host(url) == host and _sha(url.encode("ascii")) == field["field_sha256"]
                and field["year"] == year and field["publication_date"] == ed.date
                and field["date_text"] == ed.dateline and field["member_sha256"] == ed.member,
                "inconsistent Consultants listing")
        locator = f"{MEMBER}:line:{line}:byte:{offset}"
        position = ["byte", offset]
        record = dict(kind="text_url", hostname=host, original_url=url, raw_reference=url,
                      source_sha256=ed.sha256, position=position, locator=locator, year_evidence_for_target=False)
        selector = source_review.directory_entry_selector(record)
        rule = dict(id=VERSION, profile="reviewed_directory", source_id=task["source_id"],
                    source_authority=authority, source_format="tar", source_url=ed.url,
                    origin_family=task["origin_family"], input_sha256=ed.sha256, edition_sha256=ed.sha256,
                    edition_year=year, date_locator=f"{MEMBER}:line:3", year_semantics=DATE_BASIS,
                    date_semantics="reviewed_directory_edition", reviewer=reviewer,
                    entry_relation="listed_website_entry", entry_selectors=[selector],
                    reason="Published consultant entry with a designated HTTP(S) website field.")
        result = source_review._decision(task, record, line, context, [source_review._prepared_rule(task, rule)],
                                         location, receipt, task_id)
        if result is None:
            continue
        require(result["evidence_type"] == "historical_directory" and result["year"] == year,
                "different Consultants directory decision")
        witness = dict(field, recipe=VERSION, publication=TITLE, source_authority=authority,
                       date_locator=rule["date_locator"], date_basis=DATE_BASIS, source_url=ed.url,
                       edition_sha256=ed.sha256, source_file="howto.tgz", carrier_release=ed.release,
                       entry_location=locator, approved_fields=ed.fields, retained_sha256=ed.retained)
        result["initial_observation"] = result.pop("evidence")
        result["record_locator"] = dict(locator=locator, line=line, position=position, entry_location=locator)
        result["evidence"] = dict(kind="listed_website_entry", year_evidence_for_target=True, hostname=host,
                                  observed_year=year, selector=selector, source_authority=authority,
                                  date_locator=rule["date_locator"], year_semantics=DATE_BASIS, witness=witness)
        result["evidence_id"] = fingerprint(dict(review=result["evidence_id"], witness=witness))
        if _classify(result, context.binding["id"], context, policy_sha256=context.policy_sha256) == ("main", None):
            yield result
