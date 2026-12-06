"""Parser names and explicit publisher format aliases, without evidence policy."""
from .sources import FORMATS as RECORD_FORMATS


EXTRA_FORMATS = ("html", "tei", "text", "pdf", "winhelp", "installshield-v3", "json-metadata", "iso9660",
                 "archive-tar", "archive-zip", "archive-parquet", "archive-auk")
FORMATS = (*RECORD_FORMATS, *EXTRA_FORMATS)
DECLARED_ALIASES = {
    "item cdx index": "cdx",
    "application/x-cdx": "cdx",
    "application/x-cdxj": "cdxj",
    "text/x-cdx": "cdx",
    "text/x-cdxj": "cdxj",
    "application/warc": "warc",
    "application/x-warc": "warc",
    "text/html": "html",
    "application/xhtml+xml": "html",
    "text/plain": "text",
    "text/csv": "text",
    "text/tab-separated-values": "text",
    "application/tei+xml": "tei",
    "application/pdf": "pdf",
    "text pdf": "pdf",
    "image container pdf": "pdf",
    "application/winhlp": "winhelp",
    "application/x-winhelp": "winhelp",
    "application/x-installshield-z": "installshield-v3",
    "iso image": "iso9660",
    "application/x-iso9660-image": "iso9660",
    "application/x-tar": "archive-tar",
    "application/zip": "archive-zip",
    "application/x-zip-compressed": "archive-zip",
    "zip": "archive-zip",
    "zip archive": "archive-zip",
    "json": "json-metadata",
    "application/json": "json-metadata",
    "parquet": "archive-parquet",
    "apache parquet": "archive-parquet",
    "application/vnd.apache.parquet": "archive-parquet",
}


def declared_parser(value):
    if not isinstance(value, str):
        return None
    name = value.strip().casefold()
    return name if name in FORMATS else DECLARED_ALIASES.get(name)


def member_format(name):
    """Reuse adapters for actual member syntax, without guessing a schema/year.

    CSV/TSV/RDF are text references unless their actual contents identify a
    supported derivative schema. Generic JSONL has no universally defined row
    schema and needs an explicit parser declaration. Seek-based formats are
    not advertised inside gzip without a staging owner.
    """
    name = str(name).casefold()
    compressed = name.endswith(".gz")
    if compressed:
        name = name[:-3]
    endings = ((".cdxj", "cdxj"), (".cdx", "cdx"), (".warc", "warc"),
               (".arc", "arc"), (".mbox", "mbox"), (".json", "json-metadata"),
               (".tei.xml", "tei"), (".tei", "tei"),
               (".html", "html"), (".htm", "html"), (".xhtml", "html"), (".shtml", "html"))
    for ending, fmt in endings:
        if name.endswith(ending):
            return fmt
    if name.rsplit("/", 1)[-1] == "urls" or name.endswith(".urls"):
        return "urls"
    if name.rsplit("/", 1)[-1] == "hosts" or name.endswith(".hosts"):
        return "hosts"
    if (name.rsplit("/", 1)[-1] in ("readme", "index", "license", "copying")
            or name.endswith((".txt", ".text", ".csv", ".tsv", ".rdf", ".rdf.u8", ".guide", ".log",
                              ".lis", ".md", ".url", ".lst", ".asc", ".readme"))):
        return "text"
    if not compressed:
        if name.endswith((".z", ".lib")):
            return "installshield-v3"
        if name.endswith(".pdf"):
            return "pdf"
        if name.endswith((".hlp", ".m13", ".m14", ".mvb")):
            return "winhelp"
        if name.endswith(".parquet"):
            return "archive-parquet"
    return None
