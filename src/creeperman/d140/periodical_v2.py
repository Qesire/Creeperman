"""D112/D139 public issue adapter with exact catalogue dates and short OCR support."""
from __future__ import annotations

import hashlib
import re
from urllib.parse import quote

from . import ocr
from .common import MIB, require
from .periodical_dates import match


def _date(edition, stamp):
    # Preserve the D139 evidence shape byte for byte on the previous domain.
    if ocr.edition_date(edition, stamp):
        return ocr.core().metadata_date_hint(stamp)
    if extra := match(edition, stamp):
        rule, precision = extra
        return {"publication_date_rule": rule, "date_precision": precision,
                "date_missing_parts": precision != "day"}


def verify_date(edition, meta):
    fields = _date(edition, meta["field_date"])
    if fields is None:
        return False
    keys = ("publication_date_rule", "date_precision", "date_missing_parts")
    return all((k in fields) == (k in meta) and fields.get(k) == meta.get(k) for k in keys)


def fetch_public(edition, labels, get, metadata):
    """Reuse the one decoded response. The original bytes and stamp remain the date witness."""
    core = ocr.core()
    item = edition["id"]
    require(type(edition.get("doc_index")) is int and edition["doc_index"] >= 0, "missing catalogue position")
    require(core.SAFE.fullmatch(item) and not item.endswith(".")
            and re.fullmatch("[0-9a-f]{64}", edition["query_sha256"]), "catalogue reference")
    addr = "https://archive.org/metadata/" + item
    raw = get(addr, 2 * MIB)
    info = metadata["metadata"]
    # ocr.fetch already enforced the collection, availability and dark checks
    # on this same document. Keep the remaining D139 restrictions as well.
    require(info.get("identifier") == item and not metadata.get("is_dark")
            and all(str(row.get("access-restricted-item", False)).lower() in ("false", "0", "none")
                    for row in (metadata, info)), "restricted or different identifier")
    stamp = info.get("date")
    details = _date(edition, stamp)
    require(details is not None, "inconsistent edition metadata")
    year = edition["year"]
    files = [f for f in metadata["files"] if f.get("name", "").endswith("_djvu.txt")
             and not f.get("private") and not re.search(r"[/\\\x00-\x1f]", f["name"])
             and 0 < int(f.get("size", 0)) < 6 * MIB and f.get("sha1")]
    require(files, "no public OCR")
    selected = max(files, key=lambda f: int(f["size"]))
    name, size = selected["name"], int(selected["size"])
    require(sum(f["name"] == name for f in metadata["files"]) == 1, "ambiguous or non-text IA material")
    require(re.fullmatch(r"[a-f0-9]{40}", selected["sha1"]), "OCR checksum")
    link = "https://archive.org/download/" + item + "/" + quote(name, safe="")
    body = get(link, size)
    require(len(body) == size and hashlib.sha1(body, usedforsecurity=False).hexdigest() == selected["sha1"],
            "OCR checksum")
    title, volume = str(info.get("title", ""))[:512], str(info.get("volume", ""))[:96]
    meta = dict(edition=item, series=edition["series"], publication=title, volume=volume, year=year,
                year_basis="Publication metadata.date only", field_date=stamp, year_evidence_for_target=False,
                date_url=addr, date_locator="metadata.date", date_sha256=core.sha(raw), source_url=link,
                source_file=name, sha256=core.sha(body), catalogue_sha256=edition["query_sha256"],
                catalogue_row=edition["doc_index"], flags=["ocr_unverified", *core.date_warnings(item, year, title, volume)],
                verified="sha256+literal_offset", rule="azure-periodicals-v1", status="unreviewed")
    meta.update(details)
    require(not core.outside_period(meta), "known later volume")
    return body, meta, len(raw), labels
