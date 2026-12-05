"""Parser names and explicit publisher format aliases, without evidence policy."""
from .sources import FORMATS as RECORD_FORMATS


EXTRA_FORMATS = ("html", "tei", "text", "pdf", "json-metadata", "iso9660",
                 "archive-tar", "archive-parquet", "archive-auk")
FORMATS = (*RECORD_FORMATS, *EXTRA_FORMATS)
DECLARED_ALIASES = {
    "item cdx index": "cdx",
    "application/x-cdx": "cdx",
    "application/x-cdxj": "cdxj",
    "text/x-cdx": "cdx",
    "text/x-cdxj": "cdxj",
    "application/warc": "warc",
    "application/pdf": "pdf",
    "text pdf": "pdf",
    "image container pdf": "pdf",
    "iso image": "iso9660",
    "application/x-iso9660-image": "iso9660",
    "application/x-tar": "archive-tar",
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
