"""Archive95 source inventory and its edition-level links to Internet Archive."""

from datetime import date
import re
from urllib.parse import urljoin, urlsplit

from .source_formats import declared_parser
from .source_semantics import CORE_END, CORE_START

ADAPTER = "archive95-source-inventory-v1"
REVISION = "2"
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
        return ROOT if parsed.path == ROOT.rstrip("/") else parsed.path
    return ""


def aliases(url):
    """The holdings index is served with and without its trailing slash."""
    if path(url) == ROOT:
        return (url, url.rstrip("/") if url.endswith("/") else url + "/")
    return (url,)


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


def metadata(tree, url):
    """Retain source claims and native links, including non-CD collections.

    These fields describe a collection. They neither establish an individual
    cache object's request URL/date nor authorize downloading a disk image.
    """
    headings = tree.xpath("//h1")
    fields = tree.xpath("//dt[b[normalize-space()='Archive Date:']]")
    types = tree.xpath("//dt[b[normalize-space()='Type:']]")
    links = tree.xpath("//dt[b[normalize-space()='Links:']]")
    if not (len(headings) == len(fields) == len(types) == len(links) == 1):
        return None
    if fields[0].getparent() != types[0].getparent() or fields[0].getparent() != links[0].getparent():
        return None
    parent = fields[0].getparent()
    root = tree.getroottree()
    result = {"title": " ".join(headings[0].text_content().split()),
              "field_locators": {}, "links": []}
    for key, label in (("archive_date", "Archive Date:"), ("carrier_type", "Type:"),
                       ("publish_date", "Publish Date:"), ("generators", "Generators:"),
                       ("description", "Description:"), ("data_integrity", "Data Integrity:"),
                       ("remediations", "Remediations:")):
        context = tree if key in ("description", "data_integrity", "remediations") else parent
        selector = "//dt[b[normalize-space()=$label]]" if context is tree else "./dt[b[normalize-space()=$label]]"
        nodes = context.xpath(selector, label=label)
        if len(nodes) != 1:
            continue
        node = nodes[0]
        values = [node.text_content().partition(":")[2]]
        for entry in node.itersiblings():
            if entry.tag not in ("dd", "ul", "ol"):
                break
            values.append(entry.text_content())
        result[key] = " ".join(" ".join(values).split())
        result["field_locators"][key] = root.getpath(node)
    for entry in links[0].itersiblings():
        if entry.tag != "dd":
            break
        for link in entry.xpath(".//a[@href]"):
            result["links"].append({"url": urljoin(url, link.get("href")),
                "raw_href": link.get("href"), "label": " ".join(link.text_content().split()),
                "locator": root.getpath(link)})
    result["field_locators"]["links"] = root.getpath(links[0])
    result["coverage"] = period(result["archive_date"])
    result["archive_date_approximate"] = "~" in result["archive_date"]
    return result


def detail(tree, url, *, source_metadata=None):
    """Bind only the supported CD edition to its unambiguous original item."""
    source_metadata = source_metadata or metadata(tree, url)
    if (source_metadata is None or source_metadata["carrier_type"] != "CD-ROM"
            or source_metadata["coverage"] is None):
        return None
    items = set()
    for link in source_metadata["links"]:
        parsed = urlsplit(link["url"])
        if parsed.hostname == "archive.org" and IA_ITEM.fullmatch(parsed.path) and not parsed.query:
            items.add("https://archive.org" + parsed.path.rstrip("/"))
    if len(items) != 1:
        return None
    return (items.pop(), source_metadata["title"], source_metadata["coverage"],
            source_metadata["archive_date"])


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
