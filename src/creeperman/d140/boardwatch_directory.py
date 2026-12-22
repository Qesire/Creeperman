"""Replay the explicit website fields of the July/August 1997 Boardwatch directory.

Only the original verified issue is covered by this release. The reviewed
contact cards are disjoint from the table of ISP root domains. A page or
company date never supplies a capture date or a year for a different host.
"""
from __future__ import annotations

import hashlib
import re
from urllib.parse import quote

from .. import source_review
from ..competition_export import _classify
from ..core import url_host
from . import custodian_rules
from .common import decode, digest, fingerprint, require

VERSION = "boardwatch-isp-contacts-v1"
ITEM = "boardwatch-directory-of-internet-service-providers-july-august-1997"
TITLE = "Boardwatch Directory Of Internet Service Providers July August 1997"
NAME = "Boardwatch Directory of Internet Service Providers July-August 1997_djvu.txt"
URL = "https://archive.org/download/" + ITEM + "/" + quote(NAME, safe="")
METADATA = "https://archive.org/metadata/" + ITEM
BODY = "789a408f6fc85db0c9a67ca23881a4d47c57839edf23420fbc0c669b7c56099a"
SIZE = 1582015
# The digest binds the editorial template and every extracted field to
# this edition. It never includes B, A, a score or a settlement decision.
FIELDS = "fab5069ae0c3a13fcdbbd87a680b3f555ba7048338f4069b73d07ee105926845"
RULE = "reviewed_directory_edition"
_ADDRESS = re.compile(rb"(https?://www\.[A-Za-z0-9.-]+(?:/)?)")


def _sha(value):
    return hashlib.sha256(value).hexdigest()


def _fields(body):
    """Keep the literal URL bytes. Do not fix line wraps, names or OCR confusables."""
    lines = body.split(b"\n")
    positions = [0]
    for line in lines:
        positions.append(positions[-1] + len(line) + 1)

    def text(line):
        return lines[line-1].strip()

    require(len(lines) >= 37971 and text(103) == b"July/August 1997"
            and text(106) == b"Volume 2, Issue - July/August 1997"
            and text(109) == b"BOARDWATCH MAGAZINE DIRECTORY OF INTERNET SERVICE PROVIDERS",
            "different Boardwatch masthead")

    def field(start, line, listing, address, section):
        literal = address.decode("ascii")
        offset = positions[line-1] + lines[line-1].index(address)
        require(body[offset:offset+len(address)] == address, "lost directory offset")
        return dict(line=line, byte_offset=offset, section=section, listing=listing,
                    hostname=url_host(literal), original_url=literal, start_line=start,
                    card_sha256=_sha(body[positions[start-1]:positions[line-1]+len(lines[line-1])]),
                    field_sha256=_sha(address))

    # Named company contact block. The date printed after it belongs to
    # a measurement series. It is deliberately not part of either field.
    if (text(12400) == b"COMPANY DESCRIPTION" and b"CWIX" in text(12416)
            and text(12438).startswith(b"MailTo:") and text(12444).endswith(b" or")
            and not text(12445)):
        first, second = text(12444)[:-3], text(12446)
        if _ADDRESS.fullmatch(first) and _ADDRESS.fullmatch(second):
            for line, link in ((12444, first), (12446, second)):
                yield field(12400, line, "CWIX", link, "COMPANY DESCRIPTION")

    if (text(37339), text(37340)) != (b"PONTOS DE PRESENCA", b"DA RNP (POPs)"):
        return
    for line in range(37343, 37972):
        if not _ADDRESS.fullmatch(text(line)) or not text(line-1).startswith(b"MailTo:"):
            continue
        start = next((n for n in range(line-2, max(37342, line-32), -1)
                      if text(n).startswith(b"State: ")), None)
        if not start or not text(start+1).startswith(b"Institution: "):
            continue
        prefix = text(start).split(b": ", 1)[1].decode("utf-8")
        name = text(start+1).split(b": ", 1)[1].split(b" -", 1)[0].decode("utf-8")
        link = text(line)
        hit = re.fullmatch(rb"https?://www\.(pop-[a-z]{2}\.rnp\.br)/?", link)
        if not hit or not text(line-1).rstrip().endswith(hit[1]):
            continue
        yield field(start, line, prefix + " / " + name, link, "PONTOS DE PRESENCA DA RNP")


def extract(body, metadata, inspection):
    """Windows verifies raw acquisition bytes once. Only the selected fields travel."""
    require(len(body) == SIZE and _sha(body) == BODY == inspection["sha256"]
            and inspection["state"] == "received" and inspection["code"] == 200
            and inspection["bytes"] == SIZE and inspection["url"] == METADATA
            and inspection["source"] == URL and inspection["schema"] == "d140.edition-recheck.v1"
            and _sha(metadata) == inspection["meta_sha256"], "different retrieval")
    cost = inspection["cost"]
    require(cost["unknown"] is False and cost["bytes"] >= SIZE + len(metadata)
            and cost["requests"] > 0 and cost["last_status"] == 200, "incomplete acquisition")
    doc = decode(metadata)
    md = doc["metadata"]
    matches = [m for m in doc["files"] if m.get("name") == NAME]
    require(md["identifier"] == ITEM and md["date"] == "1997-08" and md["title"] == TITLE
            and md["creator"] == "Boardwatch Magazine" and len(matches) == 1
            and not matches[0].get("private") and int(matches[0]["size"]) == SIZE
            and hashlib.sha1(body, usedforsecurity=False).hexdigest() == matches[0]["sha1"],
            "different publication or OCR inventory")
    proof = dict(recipe=VERSION, source_url=URL, source_sha256=BODY, date_url=METADATA,
                 issue_date=md["date"], publication=TITLE, masthead=[103, 106, 109], rows=list(_fields(body)))
    require(fingerprint(proof) == FIELDS, "unreviewed set of contact fields")
    certificate = dict(edition=ITEM, fields=FIELDS, metadata=_sha(metadata), retrieval=fingerprint(inspection),
                       observation=inspection["id"], scope=inspection["scope"])
    return proof, certificate


def decisions(proof, certificate, *, task, receipt, reviewer, context, location):
    """Rebuild selectors from the approved extraction, then use normal directory decisions."""
    require(fingerprint(proof) == FIELDS == certificate["fields"] and certificate["edition"] == ITEM
            and digest(certificate["metadata"]) and digest(certificate["retrieval"])
            and digest(certificate["scope"]) and re.fullmatch(r"[a-f0-9]{32}", certificate["observation"])
            and task["source_url"] == URL and task["format"] == "text"
            and task["input"] == dict(sha256=BODY, bytes=SIZE), "different directory certificate")
    for field in proof["rows"]:
        line, start, offset = field["line"], field["start_line"], field["byte_offset"]
        host, addr = field["hostname"], field["original_url"]
        require(url_host(addr) == host and _sha(addr.encode("ascii")) == field["field_sha256"],
                "different website field")
        locator = f"{NAME}:line:{line}:byte:{offset}"
        position = ["byte", offset]
        selector = dict(locator=locator, hostname=host, reference=addr, position=position)
        record = dict(kind="text_url", hostname=host, original_url=addr, raw_reference=addr,
                      source_sha256=BODY, position=position, locator=locator, year_evidence_for_target=False)
        rule = dict(id=VERSION, profile="reviewed_directory", source_id=task["source_id"],
                    source_authority="Boardwatch Magazine, Directory of Internet Service Providers",
                    source_format="text", source_url=URL, origin_family=task["origin_family"],
                    input_sha256=BODY, edition_sha256=BODY, edition_year=1997,
                    date_locator=METADATA + " metadata.date, issue masthead lines 103, 106, 109",
                    year_semantics="Publication of the exact website field in the July/August 1997 directory.",
                    date_semantics=RULE, reviewer=reviewer, entry_relation="listed_website_entry",
                    entry_selectors=[selector], reason="Named contact card with an explicit HTTP website field.")
        require(receipt == dict(url=URL, http=200, bytes=SIZE, sha256=BODY)
                and location == "sha256:" + BODY, "unverified Boardwatch custody")
        result = source_review._decision(task, record, line, context,
                                         [source_review._prepared_rule(task, rule)], location, receipt,
                                         custodian_rules._hash(task))
        if result is not None:
            require(result["evidence_type"] == "historical_directory" and result["year"] == 1997,
                    "unrelated directory decision")
            witness = dict(field, recipe=VERSION, publication=TITLE, publication_date="1997-08",
                           date_url=METADATA, date_locator=rule["date_locator"], date_basis=rule["year_semantics"],
                           source_authority=rule["source_authority"], entry_location=f"lines {start}-{line}, {locator}",
                           certificate=certificate)
            # Preserve the undated literal and attach the separate editorial
            # listing judgment, just as the edition packet compiler does.
            result["initial_observation"] = result.pop("evidence")
            result["record_locator"] = dict(locator=locator, line=line, position=position,
                                             entry_location=witness["entry_location"])
            result["evidence"] = dict(kind="listed_website_entry", year_evidence_for_target=True,
                                      hostname=host, observed_year=result["year"], selector=selector,
                                      source_authority=rule["source_authority"], date_locator=rule["date_locator"],
                                      year_semantics=rule["year_semantics"], witness=witness)
            result["evidence_id"] = custodian_rules._hash(dict(review=result["evidence_id"], witness=witness))
            require(_classify(result, context.binding["id"], context, policy_sha256=context.policy_sha256)
                    == ("main", None), "directory entry failed export validation")
            yield result
