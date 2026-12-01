"""Stream classic CDX and CDXJ records with exact original URLs and archive provenance."""
import json

from .core import timestamp_year, url_host


LAYOUTS = {9: "NbamskrVg", 11: "NbamskrMSVg"}
FIELDS = {"a": "url", "m": "mime", "s": "status", "k": "digest", "r": "redirect",
          "S": "length", "V": "offset", "g": "filename"}
POINTER_FIELDS = ("digest", "redirect", "length", "offset", "filename",
                  "orig.length", "orig.offset", "orig.filename", "source-coll")


def capture_class(status, mime):
    if mime == "warc/revisit":
        return "revisit_candidate"
    if status in ("301", "302"):
        return "redirect_candidate"
    if status == "200" and mime == "text/html":
        return "html_response"
    return "other_index_record"


def observation(timestamp, row, line_number):
    if not isinstance(row, dict) or row.get("timestamp", timestamp) != timestamp:
        raise ValueError("invalid or conflicting capture timestamp")
    url = row.get("url", row.get("original"))
    if not isinstance(url, str) or row.get("original", url) != url:
        raise ValueError("missing or conflicting original URL")
    status = str(row.get("status", row.get("statuscode", "-")))
    mime = row.get("mime", row.get("mimetype", "-"))
    if not isinstance(mime, str):
        raise ValueError("invalid capture MIME")
    return {"hostname": url_host(url), "original_url": url, "observed_year": timestamp_year(timestamp),
            "kind": "capture_index_hint", "locator": f"line:{line_number}", "capture_timestamp": timestamp,
            "capture_status": status, "capture_mime": mime, "capture_class": capture_class(status, mime),
            **{key: row[key] for key in POINTER_FIELDS if key in row}}


def index_records(stream, fmt):
    layout = None
    delimiter = " "
    for n, raw in enumerate(stream, 1):
        line = raw.rstrip("\r\n")
        if not line.strip():
            continue
        if fmt == "cdx" and line.split(maxsplit=1)[0] == "CDX":
            delimiter = "\t" if line.startswith("\t") else " "
            layout = line.split()[1:]
            if len(set(layout)) != len(layout) or not {"a", "b"} <= set(layout):
                raise ValueError(f"invalid CDX header on line {n}")
            continue
        try:
            if fmt == "cdxj":
                _, timestamp, payload = line.split(maxsplit=2)
                item = observation(timestamp, json.loads(payload), n)
            else:
                values = line.split(delimiter)
                columns = layout or LAYOUTS.get(len(values))
                if not columns or len(values) != len(columns):
                    raise ValueError("unexpected CDX columns")
                record = dict(zip(columns, values))
                item = observation(record["b"], {name: record[code] for code, name in FIELDS.items()
                                                 if code in record}, n)
        except (ValueError, TypeError, KeyError) as exc:
            yield n, None, str(exc)
        else:
            yield n, item, None
