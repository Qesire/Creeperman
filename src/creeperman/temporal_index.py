"""Stream ARC/WARC or WebKB headers into a reusable temporal metadata index.

The source file is read forward once and hashed during that scan. Payload bytes
still have to be skipped (and archive compression decoded); this is not
metadata-only disk I/O. HTML is neither materialized nor parsed. The output
interprets time claims only and never qualifies a website or awards EED.
"""
from __future__ import annotations

import argparse
import base64
from collections import Counter
from datetime import datetime, timezone
from email import policy
from email.parser import BytesHeaderParser
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import re
import shutil
import tarfile
import tempfile

from . import temporal

SCHEMA = "temporal-metadata-index-v1"
PROFILES = {"warc": "warc-arc-headers-v1", "webkb-tar": "cmu-webkb-mime-headers-v1"}
MAX_HEADER_BYTES = 64 * 1024


class _HashingReader:
    """A forward-only view; the digest includes physical, compressed bytes."""

    def __init__(self, source):
        self.source = source
        self.digest = hashlib.sha256()
        self.bytes_read = 0

    def read(self, size=-1):
        data = self.source.read(size)
        self.digest.update(data)
        self.bytes_read += len(data)
        return data

    def tell(self):
        return self.bytes_read

    def seekable(self):
        return False


class _ArcHeaderObserver:
    """Retain ARC's original header before warcio creates a WARC view.

    warcio's ARC adapter generates a new WARC record ID and pads/clamps dates.
    Neither is original evidence. Keep the original line and strictly parse its
    timestamp below; byte offsets, rather than generated IDs, identify records.
    """

    def __init__(self, parser):
        self.parser = parser
        self.headers = None
        self.line = None

    def parse(self, stream, headerline=None):
        if headerline is None:
            headerline = stream.readline()
        self.line = headerline.decode("iso-8859-1") if isinstance(headerline, bytes) else headerline
        self.headers = self.parser.parse(stream, headerline)
        return self.headers

    def get_rec_type(self):
        return self.parser.get_rec_type()


def _single_header(headers, name, diagnostics):
    value = temporal.header_value(headers, name)
    if isinstance(value, list):
        diagnostics.append("duplicate_" + name.lower().replace("-", "_"))
    return value


def _row(raw, metadata, locator, diagnostics, fmt):
    result = temporal.transform(raw)
    if result["observation_year"] is None and raw.get("record_type") in ("response", "revisit"):
        diagnostics.append("observation_time_unresolved")
    if raw["source_kind"] == "webkb" and raw.get("http_date") is None:
        diagnostics.append("missing_origin_response_date")
    return {
        "schema": SCHEMA,
        "source_ref": "manifest.json#/source",
        "source_profile": PROFILES[fmt],
        "locator": locator,
        "raw": raw,
        "metadata": metadata,
        "temporal": result,
        "diagnostics": sorted(set(diagnostics)),
        "qualification": "not_evaluated",
    }


def _warc_rows(stream, stats):
    from warcio.archiveiterator import ArchiveIterator

    iterator = ArchiveIterator(stream, arc2warc=True, ensure_http_headers=False)
    observer = _ArcHeaderObserver(iterator.loader.arc_parser)
    iterator.loader.arc_parser = observer
    try:
        for ordinal, record in enumerate(iterator, 1):
            stats["entries_seen"] += 1
            diagnostics = []
            archive_headers = list(record.rec_headers.headers)
            http_headers = list(record.http_headers.headers) if record.http_headers else []
            is_arc = record.rec_headers is observer.headers
            raw = {
                "source_kind": "warc",
                "record_type": _single_header(archive_headers, "WARC-Type", diagnostics),
                "original_url": _single_header(archive_headers, "WARC-Target-URI", diagnostics),
                "warc_date": _single_header(archive_headers, "WARC-Date", diagnostics),
                "http_date": _single_header(http_headers, "Date", diagnostics),
                "last_modified": _single_header(http_headers, "Last-Modified", diagnostics),
                "record_id": record.rec_headers.get_header("WARC-Record-ID"),
                "referred_payload_date": _single_header(archive_headers, "WARC-Refers-To-Date", diagnostics),
            }
            metadata = {
                "header_view": "arc_to_warc" if is_arc else "warc",
                "archive_headers": archive_headers,
                "http_headers": http_headers,
                "http_protocol": record.http_headers.protocol if record.http_headers else None,
                "http_status_line": record.http_headers.statusline if record.http_headers else None,
                "http_status": record.http_headers.get_statuscode() if record.http_headers and record.rec_type in ("response", "revisit") else None,
                "http_content_type": _single_header(http_headers, "Content-Type", diagnostics),
                "payload_digest": record.rec_headers.get_header("WARC-Payload-Digest"),
                "block_digest": record.rec_headers.get_header("WARC-Block-Digest"),
                "revisit_profile": record.rec_headers.get_header("WARC-Profile"),
                "refers_to_record_id": record.rec_headers.get_header("WARC-Refers-To"),
                "refers_to_target_uri": record.rec_headers.get_header("WARC-Refers-To-Target-URI"),
                "refers_to_date": raw["referred_payload_date"],
                "record_truncated": record.rec_headers.get_header("WARC-Truncated"),
                "payload_digest_verified": False,
            }
            if is_arc:
                metadata["arc_header_raw"] = observer.line
                metadata["archive_headers"] = [(key, value) for key, value in archive_headers if key.lower() != "warc-record-id"]
                metadata["parser_generated_record_id_omitted"] = True
                raw["record_id"] = None
                parts = observer.line.rstrip("\r\n").rsplit(" ", 4)
                raw["arc_archive_date"] = parts[2]
                raw["original_url"] = parts[0] if not parts[0].startswith("filedesc://") else None
                try:
                    if not re.fullmatch(r"[0-9]{14}", parts[2]):
                        raise ValueError("ARC timestamp must have fourteen digits")
                    parsed = datetime.strptime(parts[2], "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
                    raw["warc_date"] = parsed.isoformat().replace("+00:00", "Z")
                except ValueError:
                    raw["warc_date"] = None
                    diagnostics.append("invalid_arc_archive_date")
            # These APIs consume the remainder without materializing the body.
            # Offsets and lengths are computed by warcio, not guessed from tell().
            offset = iterator.get_record_offset()
            length = iterator.get_record_length()
            locator = {"kind": "archive_record", "ordinal": ordinal,
                       "offset": offset, "length": length,
                       "offset_space": "physical_source_bytes"}
            yield _row(raw, metadata, locator, diagnostics, "warc")
        stats["archive_structure_warnings"] += iterator.err_count
    finally:
        iterator.close()


def _mime_header(stream, limit):
    chunks = []
    size = 0
    while size <= limit:
        line = stream.readline(limit - size + 1)
        if not line:
            return b"".join(chunks), ["missing_mime_header_terminator"]
        size += len(line)
        if size > limit:
            chunks.append(line[:len(line) - (size - limit)])
            return b"".join(chunks), ["mime_header_limit_exceeded"]
        chunks.append(line)
        if line in (b"\n", b"\r\n"):
            return b"".join(chunks), []
    raise AssertionError("unreachable")


def _webkb_rows(stream, stats, max_header_bytes):
    with tarfile.open(fileobj=stream, mode="r|*") as archive:
        ordinal = 0
        while (member := archive.next()) is not None:
            ordinal += 1
            # Python 3.12's tar stream reader still caches TarInfo objects.
            # We identify members by physical tar locators and need no cache.
            archive.members.clear()
            stats["entries_seen"] += 1
            if not member.isfile():
                stats["non_file_tar_entries_skipped"] += 1
                continue
            source = archive.extractfile(member)
            if source is None:
                raise ValueError("regular tar member has no readable data")
            with source:
                header, diagnostics = _mime_header(source, max_header_bytes)
            status_line = None
            mime_header = header
            if header.startswith(b"HTTP/"):
                first, _, mime_header = header.partition(b"\n")
                status_line = first.rstrip(b"\r").decode("iso-8859-1")
            msg = BytesHeaderParser(policy=policy.default).parsebytes(mime_header)
            headers = list(msg.raw_items())
            diagnostics.extend(type(defect).__name__ for defect in msg.defects)
            header_complete = not any(issue in diagnostics for issue in ("mime_header_limit_exceeded", "missing_mime_header_terminator"))
            raw = {"source_kind": "webkb", "collection_year": 1997,
                   "original_url": member.name.rsplit("/", 1)[-1].replace("^", "/"),
                   "http_date": _single_header(headers, "Date", diagnostics),
                   "last_modified": _single_header(headers, "Last-Modified", diagnostics),
                   "header_complete": header_complete}
            metadata = {"mime_headers": headers,
                        "header_bytes_base64": base64.b64encode(header).decode("ascii"),
                        "header_bytes_retained": len(header),
                        "header_complete": header_complete,
                        "http_status_line": status_line,
                        "content_type": _single_header(headers, "Content-Type", diagnostics),
                        "collection_context": "CMU collection description: January 1997",
                        "tar_mtime": member.mtime,
                        "tar_mtime_is_observation": False}
            locator = {"kind": "tar_member", "ordinal": ordinal, "name": member.name,
                       "offset": member.offset, "offset_data": member.offset_data,
                       "size": member.size, "offset_space": "uncompressed_tar_bytes"}
            yield _row(raw, metadata, locator, diagnostics, "webkb-tar")


def _canonical(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


def build_index(input_path, output_dir, fmt, *, max_header_bytes=MAX_HEADER_BYTES):
    """Publish an immutable directory only after a complete source scan.

    Rows refer to ``manifest.json#/source`` because its final SHA-256 is known
    only after EOF. Parsing errors abort publication; invalid date values stay
    in their rows with diagnostics. No network, baseline or EED operations run.
    """
    if fmt not in PROFILES:
        raise ValueError("format must be warc or webkb-tar")
    if type(max_header_bytes) is not int or max_header_bytes < 1:
        raise ValueError("max_header_bytes must be a positive integer")
    source_path = Path(input_path).resolve()
    output = Path(output_dir).absolute()
    if output.exists():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix="." + output.name + "-", dir=output.parent))
    stats = Counter()
    years = Counter()
    records_digest = hashlib.sha256()
    try:
        with source_path.open("rb") as source, (stage / "records.jsonl").open("xb") as out:
            before = os.fstat(source.fileno())
            reader = _HashingReader(source)
            rows = _warc_rows(reader, stats) if fmt == "warc" else _webkb_rows(reader, stats, max_header_bytes)
            for row in rows:
                data = _canonical(row)
                out.write(data)
                records_digest.update(data)
                stats["records_written"] += 1
                if row["temporal"]["observation_year"] is not None:
                    years[str(row["temporal"]["observation_year"])] += 1
                if row["diagnostics"] or row["temporal"]["issues"]:
                    stats["records_with_diagnostics"] += 1
            # tar readers may stop before physical padding; hash it too, without
            # reopening or seeking the original compressed source.
            while reader.read(1024 * 1024):
                pass
            after = os.fstat(source.fileno())
            if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                raise ValueError("source changed during indexing")
            if reader.bytes_read != after.st_size:
                raise ValueError("source scan did not consume exactly the physical file")
            out.flush()
            os.fsync(out.fileno())
        manifest = {
            "schema": SCHEMA, "state": "complete", "qualification": "not_evaluated",
            "source": {"path": str(source_path), "sha256": reader.digest.hexdigest(),
                       "size_bytes": reader.bytes_read, "format": fmt, "profile": PROFILES[fmt]},
            "operator": {"module": "creeperman.temporal_index",
                         "sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                         "temporal_schema": temporal.SCHEMA,
                         "temporal_sha256": hashlib.sha256(Path(temporal.__file__).read_bytes()).hexdigest(),
                         "warcio_version": version("warcio") if fmt == "warc" else None},
            "records": {"path": "records.jsonl", "sha256": records_digest.hexdigest(),
                        "count": stats["records_written"]},
            "statistics": dict(stats), "interpreted_year_counts": dict(sorted(years.items())),
            "io": {"source_forward_scans": 1, "source_bytes_read": reader.bytes_read,
                   "html_parsed": False, "payload_materialized": False,
                   "max_webkb_header_bytes": max_header_bytes,
                   "scope": "Payload bytes are skipped and archive compression is decoded as needed; this still incurs full source I/O."},
        }
        with (stage / "manifest.json").open("xb") as out:
            out.write(_canonical(manifest))
            out.flush()
            os.fsync(out.fileno())
        if output.exists():
            raise FileExistsError(output)
        stage.rename(output)
        return manifest
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise


def export_observations(index_dir, output_dir, *, max_shard_bytes=128*1024*1024):
    """Project a completed metadata index into the existing observation adapter.

    The manifest and records are bound before publication. Each standalone
    observation retains the source identity, physical locator, typed time and
    raw headers, so discovery-job does not depend on an unshipped neighbour.
    Original archive payloads are not reread. Missing observation years remain
    missing; collection labels never fill them. No row is qualified here.
    """
    from .core import host, url_host
    from .store import MAX_OBJECT

    if type(max_shard_bytes) is not int or not 1 <= max_shard_bytes <= MAX_OBJECT:
        raise ValueError("max_shard_bytes must be positive and no greater than Store.MAX_OBJECT")

    index = Path(index_dir)
    manifest_path = index / "manifest.json"
    manifest_bytes = manifest_path.read_bytes()
    manifest_digest = hashlib.sha256(manifest_bytes).hexdigest()
    manifest = json.loads(manifest_bytes)
    if manifest.get("schema") != SCHEMA or manifest.get("state") != "complete":
        raise ValueError("a completed temporal metadata index is required")
    source = manifest["source"]
    if source.get("format") not in PROFILES or source.get("profile") != PROFILES[source["format"]]:
        raise ValueError("unsupported temporal index source profile")
    records = manifest["records"]
    if records.get("path") != "records.jsonl":
        raise ValueError("unexpected temporal index records path")
    for digest in (source.get("sha256"), records.get("sha256")):
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("invalid temporal index fingerprint")
    output = Path(output_dir).absolute()
    if output.exists():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(prefix=".index-observations-", dir=output.parent))
    counts = Counter()
    input_digest, output_digest, rejected_digest = (hashlib.sha256() for _ in range(3))
    source_identity = {key: source[key] for key in ("sha256", "size_bytes", "format", "profile")}
    shards = []
    shard_name, shard_bytes, shard_count = "observations.jsonl", 0, 0
    shard_digest = hashlib.sha256()
    out = None
    try:
        out = (stage / shard_name).open("xb")
        with (index / records["path"]).open("rb") as inp, (stage / "rejected.jsonl").open("xb") as rejected:
            for line, raw_line in enumerate(inp, 1):
                input_digest.update(raw_line)
                if not raw_line.strip():
                    continue
                row = json.loads(raw_line)
                counts["index_records"] += 1
                if (row.get("schema") != SCHEMA or row.get("source_ref") != "manifest.json#/source"
                        or row.get("source_profile") != source["profile"]):
                    raise ValueError("temporal index row does not bind its source")
                claims, envelope, metadata = row["temporal"], row["raw"], row["metadata"]
                h, url = claims.get("subject_hostname"), claims.get("subject_url")
                if h is None or url is None:
                    rejected_row = {"index_record_line": line, "reason": "no_exact_hostname_identity", "record": row}
                    encoded = _canonical(rejected_row)
                    rejected.write(encoded)
                    rejected_digest.update(encoded)
                    counts["rejected_identity"] += 1
                    continue
                if host(h) != h or url_host(url) != h or envelope.get("original_url") != url:
                    raise ValueError("temporal index identity mismatch")
                year = claims.get("observation_year")
                if year is not None and (type(year) is not int or not 1 <= year <= 9999):
                    raise ValueError("invalid indexed observation year")
                direct_record = (envelope.get("source_kind") == "webkb" or
                                 envelope.get("record_type") in ("response", "revisit"))
                observation = {
                    "hostname": h, "original_url": url, "observed_year": year,
                    "kind": "source_page_hint" if direct_record else "archive_metadata_hint",
                    "locator": row["locator"], "source_profile": source["profile"],
                    "capture_status": metadata.get("http_status"),
                    "capture_mimetype": metadata.get("http_content_type"),
                    "capture_date": envelope.get("warc_date"), "record_id": envelope.get("record_id"),
                    "date_semantics": ("unresolved_observation_time" if year is None else
                                       "original_http_date" if envelope.get("source_kind") == "webkb" else
                                       "archive_capture_timestamp"),
                    "temporal": claims, "time_envelope": envelope, "capture_metadata": metadata,
                    "diagnostics": row.get("diagnostics", []),
                    "index_source_ref": {"manifest_sha256": manifest_digest, "pointer": "/source"},
                    "temporal_index_provenance": {
                        "manifest_sha256": manifest_digest, "records_sha256": records["sha256"],
                        "record_line": line, "original_source_ref": row["source_ref"],
                        "original_source": source_identity,
                    },
                }
                encoded = _canonical(observation)
                if len(encoded) > max_shard_bytes:
                    raise ValueError(f"observation at index line {line} exceeds max_shard_bytes")
                if shard_bytes and shard_bytes + len(encoded) > max_shard_bytes:
                    out.close()
                    shards.append({"path": shard_name, "sha256": shard_digest.hexdigest(),
                                   "bytes": shard_bytes, "count": shard_count})
                    shard_name = f"observations-{len(shards)+1:06d}.jsonl"
                    shard_digest, shard_bytes, shard_count = hashlib.sha256(), 0, 0
                    out = (stage / shard_name).open("xb")
                out.write(encoded)
                shard_digest.update(encoded)
                shard_bytes += len(encoded)
                shard_count += 1
                output_digest.update(encoded)
                counts["observations"] += 1
                counts["dated_observations"] += year is not None
            if input_digest.hexdigest() != records["sha256"] or counts["index_records"] != records["count"]:
                raise ValueError("temporal index records fingerprint/count mismatch")
        out.close()
        out = None
        shards.append({"path": shard_name, "sha256": shard_digest.hexdigest(),
                       "bytes": shard_bytes, "count": shard_count})
        if manifest_path.read_bytes() != manifest_bytes:
            raise ValueError("temporal index manifest changed during export")
        (stage / "index-manifest.json").write_bytes(manifest_bytes)
        report = {
            "schema": "temporal-index-observations-v1", "state": "complete",
            "qualification": "not_evaluated", "input_manifest_sha256": manifest_digest,
            "input_records_sha256": records["sha256"], "original_source": source_identity,
            "records": {"shards": shards, "concatenated_sha256": output_digest.hexdigest(),
                        "count": counts["observations"], "bytes": sum(part["bytes"] for part in shards)},
            "rejected": {"path": "rejected.jsonl", "sha256": rejected_digest.hexdigest(),
                         "count": counts["rejected_identity"]},
            "statistics": dict(counts), "original_source_reread": False,
            "max_shard_bytes": max_shard_bytes,
        }
        if len(shards) == 1:
            report["records"].update(path=shards[0]["path"], sha256=shards[0]["sha256"])
        (stage / "manifest.json").write_bytes(_canonical(report))
        if output.exists():
            raise FileExistsError(output)
        stage.rename(output)
        return report
    except BaseException:
        if out is not None:
            out.close()
        shutil.rmtree(stage, ignore_errors=True)
        raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--format", choices=tuple(PROFILES), required=True)
    parser.add_argument("input", type=Path)
    parser.add_argument("out_dir", type=Path, help="new output directory; must not exist")
    args = parser.parse_args(argv)
    manifest = build_index(args.input, args.out_dir, args.format)
    print(json.dumps({"records": manifest["records"]["count"], "source_sha256": manifest["source"]["sha256"],
                      "qualification": "not_evaluated"}, sort_keys=True))


if __name__ == "__main__":
    main()
