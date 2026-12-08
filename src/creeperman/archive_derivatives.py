"""Review hints from a publisher's archive dataset metadata. No row-level date assertions."""
import html
import re
from urllib.parse import unquote, urlsplit


ARCHIVAL = re.compile(r"\b(?:web[ -]archiv(?:e[sd]?|ing)|archived websites?|web[ -]crawl|WARC)\b", re.I)
PARQUET = re.compile(r"\bparquet\b", re.I)
PACKAGE = re.compile(r"(?<![\w.-])([\w.-]{1,180}?(?:\.parquet(?:\.(?:gz|zst|bz2))?|[-_.](?:parquet|auk)\.(?:tar\.(?:gz|zst)|tgz|zip))(?:\.part[0-9]+)?)(?![\w-]|\.[\w*])", re.I)
ARCHIVE_TABLE = re.compile(r"(?:^|[-_.])(?:web[-_]?graph|web[-_]?pages|full[-_]?text|domain[-_]?(?:frequency|counts?)|link[-_]?(?:graph|edges)|crawl[-_]?records)(?:[-_.]|$)", re.I)
AGGREGATE_FILE = re.compile(r"(?:^|[-_.])domain[-_]?(?:frequency|counts?)(?:[-_.]|$)", re.I)
NON_DATA = re.compile(r"(?:^|[-_.])(?:source[-_]?code|toolkit|installer|notebooks?|software|scripts?)(?:[-_.]|$)|\.(?:py|ipynb|whl|exe|jar)$", re.I)
COVERAGE = re.compile(r"\b((?:19|20)\d{2})\s*(?:[-–—]|to|through|until)\s*((?:19|20)\d{2})\b", re.I)
HARVEST_DATE = re.compile(r"\b(?:harvest(?:ed)?|crawl(?:ed)?|captur(?:ed|es?))\b[^.!?]{0,55}\bfrom\s+(?:[A-Za-z]+\s+)?((?:19|20)\d{2})\b", re.I)


_ROTEIRO_ARC = re.compile(r"AWP-Roteiro-[0-9]{14}-[0-9]{5}\.arc(?:\.gz)?", re.I)


def roteiro_migration(source_url=None, *, archive_filenames=()):
    """Identify the known Roteiro conversion, whose ARC date is file mtime."""
    try:
        source = urlsplit(source_url or "")
        if (source.scheme in ("http", "https") and source.netloc.lower() == "arquivo.pt"
                and unquote(source.path) == "/datasets/cdxj/Roteiro.cdxj"):
            return True
        names = (*archive_filenames, unquote(source.path))
    except (TypeError, ValueError, AttributeError):
        names = archive_filenames
    return any(_ROTEIRO_ARC.fullmatch(name.replace("\\", "/").rsplit("/", 1)[-1])
               for name in names if isinstance(name, str))


def describe(title, description):
    if not ARCHIVAL.search(title + " " + description[:250]):
        return {}
    text = html.unescape(re.sub(r"<[^<>]+>", " ", description))
    combined = title + " " + text
    if not (PARQUET.search(combined) or "archives unleashed" in combined.lower()):
        return {}
    names = sorted(dict.fromkeys(m[1] for m in PACKAGE.finditer(text)))[:32]
    # Column combinations, not the mere presence of a year or a code snippet
    # elsewhere in a multi-table metadata record, identify useful table shapes.
    columns = {
        "domain_counts": r"\bdomain\s*[,|\s]+\s*count\b|\bfrequency count of domains\b",
        "crawl_date_url": r"\bcrawl_date\s*[,|\s]+\s*url\b",
        "crawl_date_src_dest": r"\bcrawl_date\s*[,|\s]+\s*src\s*[,|\s]+\s*dest\b",
    }
    tables = [label for label, pattern in columns.items() if re.search(pattern, text, re.I)]
    if not names and not tables:
        return {}
    return {"named_files": names, "declared_table_shapes": tables}


def late_coverage(title, description="", **fields):
    """Compatibility helper using the same role-aware claims as source intake."""
    from .source_semantics import describe
    semantics = describe({"kind": "dataset_record", "title": title, "description": description, **fields})
    return semantics["state"] == "outside" and semantics["relations"] == ["after"]


def file_signal(record, container):
    if record["kind"] not in ("file_descriptor", "file_locator_hint", "locator_hint"):
        return None
    name = record.get("file_name") or unquote(urlsplit(record.get("url") or "").path).rsplit("/", 1)[-1]
    if record["kind"] == "locator_hint" and not PACKAGE.fullmatch(name):
        return None  # Older HTML observations did not recognize the Parquet file extension.
    if NON_DATA.search(name):
        return None
    hints = container.get("derivative_hints") or {}
    own = " ".join(str(record.get(k) or "") for k in ("title", "description", "anchor_text"))
    headings = " ".join(record.get("section_headings") or [])
    archive_context = ARCHIVAL.search(container.get("title") or "") or ARCHIVAL.search(own) or ARCHIVAL.search(headings)
    if not hints and not archive_context:
        return None
    if name in hints.get("named_files", []) or PACKAGE.fullmatch(name):
        return "archive_derivative", 24, "archive collection derivative file"
    if ARCHIVE_TABLE.search(name) and re.search(r"\.(?:csv|tsv|txt|jsonl)(?:\.(?:gz|zst|bz2))?$", name, re.I):
        return "archive_derivative", 22, "named web archive derivative table"
    return None
