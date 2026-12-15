"""Reconcile dated tar-member mentions using the sealed post-consumption receipts."""
from datetime import datetime
import hashlib
import json
import re


def read_sources(proof, source_bytes, name, records):
    """Authenticate both the complete source map and the selected result file."""
    rows = proof["files"][name]
    if (hashlib.sha256(records).hexdigest() != rows["sha256"]
            or len(records.splitlines()) != rows["rows"]
            or hashlib.sha256(source_bytes).hexdigest() != proof["sources_sha256"]):
        raise ValueError("changed source manifest or result")
    sources = json.loads(source_bytes)
    if not isinstance(sources, dict) or len(sources) != proof["checked_artifacts"]:
        raise ValueError("missing distribution receipts")
    return sources


def verify_member(r, sources):
    """A zero gzip timestamp must never assign a year. Preserve exact member offsets."""
    origin = sources[r["source_id"]]
    for k in ("source_url", "source_id", "sha256", "date_url", "date_sha256", "source_family", "version"):
        if not r[k] or origin[k] != r[k]:
            raise ValueError("source mismatch " + k)
    if (r["date_sha256"] != r["sha256"] or r["date_url"] != r["source_url"]
            or not r["source_url"].startswith("https://")
            or any(not re.fullmatch("[a-f0-9]{64}", r[k]) for k in ("member_sha256", "sha256"))):
        raise ValueError("invalid source digest or date source")
    h, start, pos = (r[k] for k in ("tar_header_offset", "tar_data_offset", "byte_offset"))
    if any(type(n) is not int or n < 0 for n in (h, start, pos)) or h % 512 or start != h + 512:
        raise ValueError("invalid tar offsets")
    suffix = "!gunzip" if r["nested_gzip"] else ""
    if (not r["member"] or type(r["nested_gzip"]) is not bool
            or r["locator"] != f"{r['member']}{suffix}:byte:{pos}"
            or not r["hostname"] or r["raw_token"].lower() != r["hostname"]):
        raise ValueError("literal locator mismatch")
    date = datetime.fromisoformat(r["field_date"])
    if date.year != r["year"] or not 1996 <= date.year <= 2001:
        raise ValueError("dated key outside historical range")
    if r["date_locator"] == "gzip header:byte:4:uint32le":
        if any(r[k] != origin[k] for k in ("year_basis", "field_date", "date_locator", "year")):
            raise ValueError("unbound distribution time")
        return "gzip"
    if (r["date_locator"] != f"tar header:byte:{h}:mtime"
            or r["field_date"] != r["member_date"] or not r["year_basis"].startswith("tar member mtime;")):
        raise ValueError("unbound member time")
    if origin["field_date"] == "1970-01-01T00:00:00+00:00":
        return "member_zero_gzip"
    if datetime.fromisoformat(origin["field_date"]) <= date:
        raise ValueError("expected earlier member")
    return "member"

