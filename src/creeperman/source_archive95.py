"""Archive95 source inventory and its edition-level links to Internet Archive."""

from datetime import date
import re
from urllib.parse import urljoin, urlsplit

from .source_formats import declared_parser
from .source_semantics import CORE_END, CORE_START

ADAPTER = "archive95-source-inventory-v1"
HOST = "archive95.net"
ROOT = "/sources/"
DETAIL = re.compile(r"/sources/[a-z0-9][a-z0-9-]*")
IA_ITEM = re.compile(r"/details/[a-zA-Z0-9_.-]+/?")
DATE = r"[12][0-9]{3}(?:-[0-9]{2}(?:-[0-9]{2})?)?"
PERIOD = re.compile(rf"~?({DATE})(?:\s+to\s+~?({DATE}))?")
CARRIER = re.compile(r"\.(?:iso|bin|img|ima|cdr|dsk|dmg|adf|hdf|mds|mdf|nrg|chd|dd|raw|zip|7z|rar|tar|gz)$", re.I)


def path(url):
    parsed = urlsplit(str(url or ""))
    if parsed.hostname == HOST and not parsed.query and not parsed.fragment:
        return parsed.path
    return ""


def accepts(url):
    target = path(url)
    return target == ROOT or DETAIL.fullmatch(target) is not None


def period(text):
    m = PERIOD.fullmatch(text.strip())
    if not m:
        return None
    start, end = m[1], m[2] or m[1]
    try:
        endpoints = [date.fromisoformat(value + {4: "-01-01", 7: "-01", 10: ""}[len(value)])
                     for value in (start, end)]
    except ValueError:
        return None
    if endpoints[0] > endpoints[1]:
        return None
    return {"startDate": start, "endDate": end}


def target_period(coverage):
    return (int(coverage["startDate"][:4]) <= CORE_END and
            int(coverage["endDate"][:4]) >= CORE_START)


def signal(record):
    if not record.get("inventory_basis"):
        return None
    source = path(record.get("inventory_source"))
    url = record.get("url") or ""
    relation = record.get("inventory_relation")
    if relation == "series_edition" and source == ROOT and DETAIL.fullmatch(path(url)):
        return "listed Archive95 source edition with archival coverage"
    target = urlsplit(url)
    if (relation == "original_catalog" and DETAIL.fullmatch(source) and
            target.hostname == "archive.org" and IA_ITEM.fullmatch(target.path)):
        return "original catalogue linked by Archive95 source edition"
    return None


def index_entry(record):
    return (record.get("inventory_projection") == ADAPTER
            and record.get("inventory_relation") == "series_edition"
            and bool(signal(record)))


def inventory(tree, url):
    """Yield edition links only from the actual alphabetical holdings."""
    headings = tree.xpath("//h1[normalize-space()='Data Sources']")
    if len(headings) != 1:
        return
    in_holdings = False
    for row in headings[0].itersiblings():
        if row.tag == "h2":
            in_holdings = re.fullmatch("[A-Z]", row.text_content().strip()) is not None
        if row.tag != "p" or not in_holdings:
            continue
        links = row.xpath("./a[@href] | ./b/a[@href]")
        if len(links) != 1:
            continue
        link = links[0]
        edition = urljoin(url, link.get("href"))
        if not DETAIL.fullmatch(path(edition)):
            continue
        # The list prints the archival period after the final comma. The
        # detail page independently supplies the date used for the file.
        coverage = period(" ".join(row.text_content().split()).rsplit(",", 1)[-1])
        if coverage and target_period(coverage):
            yield edition, " ".join(link.text_content().split()), coverage


def detail(tree, url):
    """Return the edition's own archive-date field and unambiguous original item."""
    headings = tree.xpath("//h1")
    fields = tree.xpath("//dt[b[normalize-space()='Archive Date:']]")
    types = tree.xpath("//dt[b[normalize-space()='Type:']]")
    links = tree.xpath("//dt[b[normalize-space()='Links:']]")
    if not (len(headings) == len(fields) == len(types) == len(links) == 1):
        return None
    if fields[0].getparent() != types[0].getparent() or fields[0].getparent() != links[0].getparent():
        return None
    if types[0].text_content().partition(":")[2].strip() != "CD-ROM":
        return None
    label = " ".join(fields[0].text_content().partition(":")[2].split())
    coverage = period(label)
    if coverage is None:
        return None
    items = set()
    for entry in links[0].itersiblings():
        if entry.tag != "dd":
            break
        for link in entry.xpath(".//a[@href]"):
            parsed = urlsplit(urljoin(url, link.get("href")))
            if parsed.hostname == "archive.org" and IA_ITEM.fullmatch(parsed.path) and not parsed.query:
                items.add("https://archive.org" + parsed.path.rstrip("/"))
    if len(items) != 1:
        return None
    return items.pop(), " ".join(headings[0].text_content().split()), coverage, label


def carrier(rows):
    """Match a single original ISO within the exact linked IA item."""
    names = {}
    for row, record in rows:
        name = record.get("file_name") or ""
        if record.get("file_role") in (None, "original") and CARRIER.search(name):
            names.setdefault(name, []).append((row, record))
    if not names:
        return "no_original_carrier", None
    if len(names) != 1:
        return "ambiguous_carriers", None
    name, versions = next(iter(names.items()))
    if not name.lower().endswith(".iso"):
        return "unsupported_carrier", None
    verified = [(row, record) for row, record in versions
                if record.get("file_role") == "original" and record.get("url")
                and declared_parser(record.get("format")) in (None, "iso9660")
                and re.fullmatch(r"[0-9a-f]{40}", str(record.get("declared_sha1") or ""), re.I)
                and str(record.get("size") or "").isdigit() and int(record["size"]) > 0]
    if not verified:
        return "incomplete_file_metadata", None
    if len({(record["declared_sha1"].lower(), int(record["size"])) for _, record in verified}) != 1:
        return "conflicting_file_metadata", None
    for _, record in versions:
        access = record.get("access_hint") or {}
        if any(str(access.get(key)).lower() in ("true", "1", "yes") for key in ("private", "restricted_item")):
            return "restricted_carrier", None
    return "bound", verified[0]
