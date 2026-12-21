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


# V1 is kept above for replay of already reviewed directory editions. V2
# dates the individual named site record, never the gzip or a neighbouring row.
SITE_RECIPE = "lsm-site-v2"
_MARKER = re.compile(rb"(?im)^(?:(End)(Begin[1-4]?)?|(Begin[1-4]?))[ \t]*\r?$")
_LABEL = re.compile(rb"^([ \t]*)([a-z][a-z0-9 _.-]{0,31}):(?!=|//)[ \t]*(.*)$", re.I)
_SITES = {
    "primarysite", "alternatesite", "originalsite", "secondarysite",
    "website", "wwwsite", "homepage", "webpage", "officialhomepage",
    "wwwaccess", "projecturl", "projecthomepage", "www", "url",
}
_MONTHS = {name: i for i, name in enumerate(
    "january february march april may june july august september october november december".split(), 1)}
_MONTHS.update({k[:3]: v for k, v in _MONTHS.items()})
_MONTHS.update(sept=9, dez=12, okt=10, marzo=3, januari=1, juli=7, set=9)
_WEEKDAY = re.compile(r"^(?:mon(?:day)?|tue(?:sday)?|wed(?:nesday)?|thu(?:rsday)?|thr|"
                      r"fri(?:day)?|sat(?:urday)?|sun(?:day)?)[,. ]+")
_CLOCK = re.compile(r"(?<!\S)(?:[01]?\d|2[0-3]):[0-5]\d(?::[0-5]\d)?"
                    r"(?:\s+(?:am|pm))?(?:\s+(?:[a-z]{2,5}(?:\s+dst)?|[+-]\d{4}))?(?=\s|$)")


def _calendar_year(value):
    if not value.isdigit() or len(value) not in (2, 4):
        return None
    if len(value) == 4:
        return int(value)
    return (1900 if int(value) >= 50 else 2000) + int(value)


def _printed_dates(text):
    """Parse a complete civil date. Return feasible readings before range checks."""
    s = " ".join(text.lower().strip().split())
    s = _WEEKDAY.sub("", s)
    s = re.sub(r"^\$date:\s*(.*?)\s*\$$", r"\1", s)
    s = re.sub(r"\s+version\s+[0-9]+(?:\.[0-9]+)+$", "", s)
    s = re.sub(r"\s+-\s+korean time\.?$", "", s)
    s = _CLOCK.sub(" ", s).strip()
    s = re.sub(r"(?<=[0-9])(?:st|nd|rd|th)\b", "", s).rstrip(".")
    values = set()

    def add(y, m=None, d=None):
        year = _calendar_year(y)
        if year is None or not 1900 <= year <= 2099:
            return
        if m is None:
            values.add(f"{year:04}")
            return
        try:
            month = _MONTHS.get(m) if m.isalpha() else int(m)
            if not month or month > 12 or (m.isdigit() and len(m) > 2):
                return
            if d is None:
                values.add(f"{year:04}-{month:02}")
            elif d.isdigit() and 1 <= len(d) <= 2:
                values.add(date(year, month, int(d)).isoformat())
        except ValueError:
            return

    if re.fullmatch(r"[0-9]{4}", s):
        add(s)
    elif re.fullmatch(r"(?:[0-9]{6}|[0-9]{8})", s):
        # Compact forms are in active use in *both* orders in the archive.
        add(s[:-4], s[-4:-2], s[-2:])
        add(s[4:], s[:2], s[2:4])
        add(s[4:], s[2:4], s[:2])
    elif re.fullmatch(r"[a-z0-9]+(?:[ ./,'-]+[a-z0-9]+)*", s):
        parts = re.findall(r"[0-9]+|[a-z]+", s)
        if len(parts) == 2:
            a, b = parts
            if len(a) == 4 and a.isdigit():
                add(a, b)
            elif b.isdigit() and (len(b) == 4 or (a in _MONTHS and b != "01")):
                add(b, a)
        if len(parts) == 3:
            a, b, c = parts
            if len(a) == 4 and a.isdigit():
                add(a, b, c)
            elif a in _MONTHS:
                add(c, a, b)
            elif b in _MONTHS:
                add(c, b, None if a == "00" else a)
            elif a.isdigit() and b.isdigit() and c.isdigit():
                add(c, a, b)
                add(c, b, a)
                # Conventional slash dates are year-last. A two-digit
                # year comes first only when there is no such reading.
                if len(a) == 2 and len(c) <= 2 and ("/" not in s or not values):
                    add(a, b, c)
    return values


def _revision_evidence(text):
    pair = re.fullmatch(r"([^()]+)\(([^()]+)\)", text.strip())
    readings = [_printed_dates(s) for s in (pair.groups() if pair else (text,))]
    if not all(readings):
        return None
    alternatives = sorted(set.union(*readings))
    years = {int(d[:4]) for d in alternatives}
    if len(years) != 1 or not years.issubset(YEARS):
        return None
    # An exact annual claim may have ambiguous day/month. Never invent a day.
    precision = next(n for n in (10, 7, 4)
                     if all(len(d) >= n and d[:n] == alternatives[0][:n] for d in alternatives))
    return dict(edition=alternatives[0][:precision], date_precision={4: "year", 7: "month", 10: "day"}[precision],
                date_alternatives=alternatives)


def revision_year(text):
    """Return the only supportable target year of Entered-date, if there is one."""
    stamp = _revision_evidence(text)
    return int(stamp["edition"][:4]) if stamp else None


def _blocks(body):
    start = None
    for tag in _MARKER.finditer(body):
        # Some consecutive records literally meet at "EndBegin3".
        if tag[1] and start is not None:
            yield start, tag.start(2) if tag[2] else tag.end()
            start = None
        if tag[2] or tag[3]:
            start = tag.start(2) if tag[2] else tag.start()


def _site_fields(block):
    """Bind continuation lines to a typed field, terminating on any new label."""
    field = None
    offset = 0
    for raw in block.splitlines(keepends=True):
        line = raw.rstrip(b"\r\n")
        base, offset = offset, offset + len(raw)
        match = _LABEL.match(line)
        if match:
            label = match[2].decode("ascii").strip().lower()
            role = re.sub(r"[- _.]", "", label)
            if not match[1] or role not in {"url", "www"}:
                field = (role, label, base + match.start(2))
            if field is not None:
                yield (*field, base + match.start(3), match[3])
        elif line.strip():
            if field and line[:1] in (b" ", b"\t") and field[0] in _SITES:
                yield (*field, base, line)
            else:
                field = None


def _site_literals(line):
    from ..source_text import literal_rows

    text = line.decode("latin1")
    previous = 0
    for row in literal_rows(text):
        raw = row["raw_reference"]
        pos = row["position"][1]
        if row["extraction"]["status"] != "accepted" or not re.match("(?i)^https?://", raw):
            continue
        name = row["hostname"]
        prefix = text[previous:pos].lower().strip()
        # A separate ftp:// mirror is not itself a website. Nor is a URL
        # mentioned in a remark, an email, another URL's query or signature.
        if prefix not in {name + ":", name} and not re.fullmatch(
                r"(?:ftp://\S+\s*[,;]?\s*)*(?:[,;/+&]|or|and)?\s*(?:[<(]|<a\s+href=[\"'])?"
                r"(?:(?:(?:product|company)\s+)?url:?\s*|[0-9]+(?:\.[0-9]+)?(?:k|m)b?\s*)?", prefix):
            return
        try:
            target = urlsplit(raw)
            if (target.username is None and target.password is None and target.hostname == name
                    and url_host(raw) == name and text[pos:pos+len(raw)] == raw):
                previous = pos + len(raw)
                yield row
        except (ValueError, UnicodeError):
            continue


def site_observations(body, *, source_url):
    """Produce undated observations for a new, separately versioned parser job.

    The LSM file list on a following line is not part of the HTTP address.
    Preserve the absolute byte/character coordinates of the original field
    without modifying a previous parser stream or claiming year evidence.
    """
    from ..source_execution import _literal_records

    require(re.fullmatch(re.escape(ARCHIVE) + r"LSM\.\d{4}-\d{2}-\d{2}\.gz", source_url),
            "unknown LSM original")
    for start, end in _blocks(body):
        block = body[start:end]
        if not ADDRESS.search(block):
            continue
        fields = list(_site_fields(block))
        titles = [line for role, _, _, _, line in fields if role == "title"]
        if len(titles) != 1 or not titles[0].strip():
            continue
        for role, _, _, at, line in fields:
            if role not in _SITES or not ADDRESS.search(line):
                continue
            base = start + at
            for literal in _site_literals(line):
                literal["position"][1] += base
                details = literal["extraction"]
                for key in ("character_start", "character_end"):
                    details[key] += base
                details["fragments"] = [[a+base, b+base] for a, b in details["fragments"]]
                details["channel"] = "lsm_site_field"
                for kind, record in _literal_records(literal, {"source_url": source_url}, "document"):
                    if kind == "observation":
                        yield record


def site_decisions(body, *, source_url, input_sha256, catalog_sha256, catalog_date=None, counts=None):
    """Emit exact selectors and witnesses from preverified expanded Latin-1 bytes.

    Use read_site_decisions for a stored gzip. This low-level method grants no
    approval. A catalogue timestamp can only veto a future revision. It cannot
    resolve two candidate years, or supply a missing date.
    """
    if counts is None:
        counts = {}

    def count(key):
        counts[key] = counts.get(key, 0) + 1

    for start, end in _blocks(body):
        count("blocks")
        block = body[start:end]
        if not ADDRESS.search(block):
            continue
        titles, stamps, sites = [], [], []
        for role, field, field_at, at, line in _site_fields(block):
            if role == "title":
                titles.append(line.decode("latin1").strip())
            elif role == "entereddate":
                stamps.append((field_at, line.decode("latin1").strip()))
            elif role in _SITES and ADDRESS.search(line):
                for item in _site_literals(line):
                    sites.append((field, field_at, at + item["position"][1],
                                  item["hostname"], item["raw_reference"]))
        if not sites:
            count("no_site_field")
            continue
        count("named_site_blocks")
        if len(titles) != 1 or not titles[0]:
            count("missing_or_multiple_titles")
            continue
        if not stamps or not all(text for _, text in stamps):
            count("missing_date")
            continue
        dates = [_revision_evidence(text) for _, text in stamps]
        if not all(dates):
            count("invalid_ambiguous_or_out_of_range_date")
            continue
        if len({s["edition"][:4] for s in dates}) != 1:
            count("conflicting_years")
            continue
        bound = catalog_date.isoformat() if catalog_date else None
        if bound and any(all(value > bound for value in s["date_alternatives"]) for s in dates):
            count("future_date")
            continue
        stamp = dates[0]
        if len(stamps) > 1:
            alternatives = sorted(set().union(*(s["date_alternatives"] for s in dates)))
            if len(alternatives) > 1:
                stamp = dict(edition=stamp["edition"][:4], date_precision="year",
                             date_alternatives=alternatives)
        year = int(stamp["edition"][:4])
        block_sha = hashlib.sha256(block).hexdigest()
        for field, field_at, pos, name, raw in sites:
            offset = start + pos
            entered = stamps[0][1]
            selector = dict(locator="document", position=["character", offset], hostname=name, reference=raw)
            witness = dict(
                recipe=SITE_RECIPE, hostname=name, original_url=raw, listing=titles[0],
                source_url=source_url, input_sha256=input_sha256, catalog=ARCHIVE,
                catalog_sha256=catalog_sha256, catalog_date=bound, format="gzip/latin1",
                start=start, end=end, entry_sha256=block_sha, field=field, field_offset=start+field_at,
                url_offset=offset, entry_location=f"gzip:expanded:{start}:{end}:field:{field}:url:{offset}",
                date_basis="LSM Entered-date in the same named website listing: " + entered,
                entered=entered, date_field_offset=start+stamps[0][0],
                date_fields=[[start+p, t] for p, t in stamps], field_definition=TEMPLATE, project=PROJECT,
                replay="creeperman.d140.lsm_directory.read_site_decisions", **stamp)
            count("typed_dated_appearances")
            yield dict(selector=selector, witness=witness, year=year)


def read_site_decisions(path, catalog, *, url, original, catalog_sha256, expanded, counts=None):
    """Replay the exact retained gzip, catalogue link and bounded member."""
    name = path.name
    require(re.fullmatch(r"LSM\.[0-9]{4}-[0-9]{2}-[0-9]{2}\.gz", name)
            and url == ARCHIVE + name, "unknown LSM volume")
    checked(path, original["bytes"], original["sha256"])
    require(type(expanded) is int and expanded > 0, "missing uncompressed length")
    listing = catalog.read_bytes()
    link = b'href="' + name.encode("ascii") + b'"'
    require(hashlib.sha256(listing).hexdigest() == catalog_sha256 and listing.count(link) == 1,
            "unverified LSM manifest")
    # Only the listing's own date cell can veto a chronology conflict. Neither
    # the filename, filesystem mtime nor compression time supplies evidence.
    row = listing.split(link, 1)[1].split(b"</tr>", 1)[0]
    stamp = re.search(rb"</a>\s*</td>\s*<td\b[^>]*>\s*(\d{4}-\d{2}-\d{2})(?:\s|<)", row)
    bound = date.fromisoformat(stamp[1].decode("ascii")) if stamp else None
    with gzip.open(path, "rb") as stream:
        body = stream.read(expanded + 1)
    require(len(body) == expanded, "wrong directory member size")
    checked(path, original["bytes"], original["sha256"])
    yield from site_decisions(body, source_url=url, input_sha256=original["sha256"],
                              catalog_sha256=catalog_sha256, catalog_date=bound, counts=counts)
