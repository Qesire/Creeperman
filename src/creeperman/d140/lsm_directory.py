"""Bind named distribution sites to original LSM directory entries on the review machine.

A report of a package or author in free text is never a listing. The LSM
submission date describes a revision. A retained edition must independently
identify the listing and its date. The operator, not the acquisition agent,
selects the admissible exact entries for the current trial.
"""
from __future__ import annotations

import gzip
import hashlib
import re
from datetime import date, datetime
from urllib.parse import urlsplit

from ..core import YEARS, url_host
from .common import checked, require

ARCHIVE = "https://www.ibiblio.org/pub/Linux/docs/LSM/"
TEMPLATE = "https://www.ibiblio.org/pub/linux/LSM-TEMPLATE.html"
PROJECT = "https://lsm.qqx.org/"
AUTHORITY = "Linux Software Map, software directory maintained by the LSM project, preserved by ibiblio"
BLOCK = re.compile(rb"(?im)^(Begin[1-4]?|End)[ \t]*\r?$")
FIELD = re.compile(rb"(?im)^([a-z][\w .-]{1,31}):[ \t]*([^\r\n]*)\r?$")
ROLE = {"primary-site", "alternate-site", "original-site"}
ADDRESS = re.compile(rb"(?i)https?://[^\s<>]+")


def revision(text):
    """A reconciliation hint only. Never derive an annual fact from this."""
    text = " ".join(text.split())
    for fmt in ("%Y-%m-%d", "%d%b%y", "%d%b%Y", "%B %d, %Y", "%d %B %Y", "%d %b %Y",
                "%b %d %Y", "%d-%m-%Y", "%d.%m.%Y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            pass
    # Unambiguous numeric dates only.
    for fmt in ("%m/%d/%y", "%m/%d/%Y"):
        try:
            dt = datetime.strptime(text, fmt).date()
        except ValueError:
            continue
        if dt.month == dt.day or dt.day > 12:
            return dt
    return None


def named_entries(body, edition):
    begin = None
    for tag in BLOCK.finditer(body):
        if tag[1].lower() != b"end":
            begin = tag.start()
            continue
        if begin is None:
            continue
        start, end, begin = begin, tag.end(), None
        block = body[start:end]
        fields = list(FIELD.finditer(block))
        titles = [m for m in fields if m[1].lower() == b"title"]
        stamps = [m for m in fields if m[1].lower() == b"entered-date"]
        if len(titles) != 1 or len(stamps) != 1:
            continue
        title = titles[0][2].decode("latin1").strip()
        if not title:
            continue
        stamp = stamps[0][2].decode("latin1").strip()
        changed = revision(stamp)
        for f in fields:
            role = f[1].decode("ascii").lower()
            if role not in ROLE:
                continue
            # A typed field can have an annotated prefix (host: http://host/).
            # Never look into the next field, descriptions or signatures.
            address = ADDRESS.search(f[2])
            if address is None:
                continue
            offset = start + f.start(2) + address.start()
            try:
                value = address[0].decode("ascii")
                target = urlsplit(value)
                name = url_host(value)
                prefix = f[2][:address.start()].strip().decode("ascii").lower()
                if (target.username is not None or target.password is not None
                        or prefix not in ("", name + ":") or target.hostname != name):
                    continue
            except (ValueError, UnicodeError, AttributeError):
                continue
            evidence = dict(listing=title, field=role, original_url=value, hostname=name,
                            entry_location=f"gzip:expanded:{start}:{end}:field:{role}:url:{offset}",
                            start=start, end=end, url_offset=offset, entry_sha256=hashlib.sha256(block).hexdigest(),
                            edition=edition.isoformat(), entered=stamp, revision=changed.isoformat() if changed else None,
                            template=TEMPLATE, project=PROJECT)
            yield evidence


def read_edition(path, catalog, *, url, original, catalog_sha256, expanded):
    name = path.name
    stamp = date.fromisoformat(name[4:-3])
    require(name == "LSM." + stamp.isoformat() + ".gz" and stamp.year in YEARS and url == ARCHIVE + name,
            "unknown directory edition")
    checked(path, original["bytes"], original["sha256"])
    require(type(expanded) is int and expanded > 0, "missing uncompressed length")
    listing = catalog.read_bytes()
    require(hashlib.sha256(listing).hexdigest() == catalog_sha256
            and b'href="' + name.encode("ascii") + b'"' in listing, "unverified edition manifest")
    with gzip.open(path, "rb") as inp:
        body = inp.read(expanded + 1)
    require(len(body) == expanded, "wrong directory member size")
    for entry in named_entries(body, stamp):
        yield {**entry, "catalog_sha256": catalog_sha256, "catalog": ARCHIVE,
               "date_basis": f"LSM edition {name} at {ARCHIVE}, exact named site in the cited entry",
               "format": "gzip/latin1", "replay": "creeperman.d140.lsm_directory.read_edition"}


def spec(task, edition):
    return dict(id="lsm-directory-" + edition.isoformat() + "-v1", profile="reviewed_directory",
                source_url=task["source_url"], input_sha256=task["input"]["sha256"],
                edition_year=edition.year, entry_relation="listed_website_entry", source_authority=AUTHORITY,
                reviewer="D140/LSM-directory-review-v1", date_locator=ARCHIVE + " listing for LSM." +
                edition.isoformat() + ".gz and linked edition bytes",
                year_semantics="Calendar year of a dated LSM website listing, not creation or first availability",
                reason="Named software entry with explicit HTTP(S) distribution site in the directory field, "
                       "verified against the catalogued edition and exact retained parser position.")
