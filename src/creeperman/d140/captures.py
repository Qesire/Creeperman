"""Physical ARC/WARC headers. The carrier and HTTP timestamps stay separate."""
from collections import Counter
from urllib.parse import urlsplit

from ..core import url_host
from ..temporal_index import _warc_rows
from .common import digest, integer, require


def validate_collection(task):
    # Live releases must be curated outside the worker. Do not dispatch public
    # aggregates or an unscoped IA dump just because its name ends in .arc.gz.
    if task["transport"] == "https":
        require(task["contract"] == "independent-collection-v1"
                and task.get("provenance", {}).get("candidate_id")
                and task["input"].get("bytes") and task["action"] == "consume",
                "require a reviewed independent archive candidate")
        name = urlsplit(task["source_url"]).hostname
        require(name not in ("web.archive.org", "index.commoncrawl.org"), "large main index excluded")
    require(task["action"] == "consume", "partial archives cannot certify a capture stream")


def approved(task, releases):
    """Require an operator-reviewed collection and a negative main-index comparison for this object."""
    key = task["provenance"]["candidate_id"]
    proof = releases.get(key)
    require(isinstance(proof, dict) and proof.get("url") == task["source_url"]
            and proof.get("object_identity") == task["object_identity"]
            and proof.get("independent") is True and proof.get("collection")
            and proof.get("reviewer") and proof.get("index_matches") == 0,
            "independent archive or index coverage unverified")
    digest(proof["index_receipt_sha256"])
    digest(proof["collection_receipt_sha256"])
    integer(proof["checked_captures"], 1)
    checked = integer(proof["checked_host_years"], 1, proof["checked_captures"])
    fresh = integer(proof["baseline_new_keys"], 1, checked)
    digest(proof["baseline_receipt_sha256"])
    # Keep the acceptance threshold in the signed-off release, not in the parser.
    minimum = integer(proof["min_new_per_mille"], 1, 1000)
    require(fresh * 1000 >= minimum * checked, "baseline overlap exceeds reviewed limit")
    integer(proof["first_year"], 1996, 2001)
    integer(proof["last_year"], proof["first_year"], 2001)


def captures(path, fmt):
    from warcio.exceptions import ArchiveLoadFailed
    stats = Counter()
    try:
        with path.open("rb") as stream:
            for row in _warc_rows(stream, stats):
                meta, raw, pos = row["metadata"], row["raw"], row["locator"]
                arc = meta["header_view"] == "arc_native"
                require(arc == (fmt == "arc"), "archive format changed")
                loc = f"{fmt}-record:{pos['ordinal']}:{pos['offset']}+{pos['length']}"
                typ = raw["record_type"]
                if typ not in ("response", "resource", "revisit"):
                    yield "rejection", {"reason": "not_a_capture", "locator": loc, "record_type": typ}
                    continue
                try:
                    host = url_host(raw["original_url"])
                except (ValueError, AttributeError, TypeError):
                    yield "rejection", {"reason": "unresolved_capture_url", "locator": loc}
                    continue
                stamp = raw.get("arc_archive_date") if arc else raw["warc_date"]
                if arc:
                    raw = {**raw, "source_kind": "arc", "archive_date": stamp}
                    raw.pop("warc_date", None)
                diagnostics = row["diagnostics"]
                dated = (typ == "response" and not diagnostics and not row["temporal"]["issues"]
                         and not meta["record_truncated"])
                yield "observation", {
                    "hostname": host, "original_url": raw["original_url"],
                    "observed_year": row["temporal"]["observation_year"] if dated else None,
                    "kind": "source_page_hint", "locator": loc, "archive_position": pos,
                    "capture_timestamp": stamp, "capture_status": meta["http_status"],
                    "mime": meta["http_content_type"], "payload_digest": meta["payload_digest"],
                    "record_type": typ, "time_envelope": raw, "diagnostics": diagnostics,
                    "date_semantics": "ARC-archive-date" if arc else "WARC-Date",
                    "record_truncated": meta["record_truncated"]}
    except ArchiveLoadFailed as exc:
        raise ValueError("invalid archive framing") from exc
    require(stats["entries_seen"] and not stats["archive_structure_warnings"], "incomplete capture stream")
