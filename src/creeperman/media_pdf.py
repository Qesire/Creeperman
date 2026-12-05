"""Recover PDF review homepages from selected ISO extents, without an ISO copy.

The result is an undated reference inventory. A supplied annual host file can
screen exact hostnames locally; neither a directory file count nor membership
in this inventory establishes a website year or a new EED contribution.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import nullcontext
import hashlib
import json
import os
from pathlib import Path

from .core import canonical
from .locking import collector_lock
from .media_reader import ISOReader, MediaError, RangeReader, _local_identity
from .source_pdf import pdf_records


class _Output:
    def __init__(self, path):
        self.path = Path(path)
        self.stream = self.path.open("xb")
        self.digest, self.bytes, self.rows = hashlib.sha256(), 0, 0

    def write(self, value):
        raw = canonical(value)
        self.stream.write(raw)
        self.digest.update(raw)
        self.bytes += len(raw)
        self.rows += 1

    def close(self):
        if not self.stream.closed:
            self.stream.flush()
            os.fsync(self.stream.fileno())
            self.stream.close()
        return {"path": self.path.name, "sha256": self.digest.hexdigest(), "bytes": self.bytes,
                "records": self.rows}


def _json(path, value):
    with Path(path).open("wb") as stream:
        stream.write(canonical(value))
        stream.flush()
        os.fsync(stream.fileno())


def _pdf_members(reader, root):
    pending = [(root, frozenset())]
    selected = []
    while pending:
        path, ancestors = pending.pop()
        entries = reader.list_dir(path)
        extent = reader.records[path.rstrip("/") or "/"].extent_location()
        if extent in ancestors:
            raise MediaError("cyclic ISO directory at " + path)
        ancestors = ancestors | {extent}
        for entry in entries:
            if entry["is_dir"]:
                pending.append((entry["member_path"], ancestors))
            elif entry["member_path"].rsplit(";", 1)[0].lower().endswith(".pdf"):
                selected.append(reader.member_info(entry["member_path"]))
    # Reading adjacent extents together reuses the range cache's nearby blocks.
    return sorted(selected, key=lambda entry: (entry["byte_offset"], entry["member_path"]))


def _host_file(path, hosts):
    digest, size = hashlib.sha256(), 0
    with Path(path).open("xb") as stream:
        for hostname in sorted(hosts):
            raw = hostname.encode("ascii") + b"\n"
            stream.write(raw)
            digest.update(raw)
            size += len(raw)
        stream.flush()
        os.fsync(stream.fileno())
    return {"path": Path(path).name, "sha256": digest.hexdigest(), "bytes": size,
            "unique_hosts": len(hosts)}


def subtract_baseline(hosts, path):
    """Hold extracted hosts only; scan a supplied exact-host annual text once."""
    path = Path(path)
    if not hosts:
        return set(), {"path": str(path), "bytes_read": 0, "fully_scanned": False,
            "overlap_hosts": 0, "outside_baseline_hosts": 0,
            "scope": "no reference hosts; baseline read unnecessary"}
    before = _local_identity(path.stat())
    remaining = {h.encode("ascii") for h in hosts}
    digest, size, lines = hashlib.sha256(), 0, 0
    carry = b""
    with path.open("rb") as stream:
        while remaining and (block := stream.read(1024 * 1024)):
            digest.update(block)
            size += len(block)
            rows = (carry + block).split(b"\n")
            carry = rows.pop()
            for row in rows:
                remaining.discard(row.rstrip(b"\r"))
                lines += 1
        if carry and size == before[2]:
            remaining.discard(carry.rstrip(b"\r"))
            lines += 1
    if before != _local_identity(path.stat()):
        raise MediaError("baseline file changed during screening")
    return {h.decode("ascii") for h in remaining}, {
        "path": str(path), "bytes": before[2], "bytes_read": size, "lines_read": lines,
        "fully_scanned": size == before[2],
        **({"sha256": digest.hexdigest()} if size == before[2] else {"prefix_sha256": digest.hexdigest()}),
        "overlap_hosts": len(hosts) - len(remaining), "outside_baseline_hosts": len(remaining),
        "comparison": "exact host lines; www, bare hosts and subdomains remain distinct",
        "scope": "reference-host screening only; website-year qualification not performed"}


def extract_pdf_directory(reader, out, *, container, source_id, origin_family,
                          directory="/CATALOG/PUBFILES", baseline=None, baseline_year=None):
    """Parse first pages directly from seekable extents and retain no PDF files."""
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    selected = _pdf_members(reader, directory)
    paths = [entry["member_path"] for entry in selected]
    transport = reader.source if isinstance(reader.source, RangeReader) and not reader.source.cache_only else None
    run_end = physical_end = 0
    references = _Output(out / "references.jsonl")
    members = _Output(out / "members.jsonl")
    counts, hosts = Counter(selected_pdf_members=len(selected)), set()
    files = {}
    try:
        for index, info in enumerate(selected):
            member = {**info, "container_source_url": container.get("url"),
                      "container_identity": container,
                      "locator": "iso:iso_path:" + info["member_path"]}
            task = {"source_id": source_id, "origin_family": origin_family,
                    "source_url": "", "container_source_url": container.get("url"),
                    "record_locator": member["locator"], "media_member": member}
            metadata = {}

            def progress(phase, values):
                if "pdf_metadata" in values:
                    metadata.update(values["pdf_metadata"])

            error = None
            try:
                if transport is not None:
                    if index >= run_end:
                        # Coalesce only adjoining selected small extents. A
                        # larger PDF remains seek-read page by page, without a
                        # whole-member prefetch or a parser size limit.
                        run_end, physical_end = reader._member_run(
                            paths, index, transport.block_size, transport.block_size)
                    transport._member_end = physical_end
                with reader.open_file(info["member_path"]) as stream:
                    for kind, row in pdf_records(stream, task, progress, first_page_only=True):
                        counts[kind + "_records"] += 1
                        if kind == "observation":
                            hosts.add(row["hostname"])
                        references.write({"schema": "media-pdf-reference-v1", "record_type": kind,
                            "source_id": source_id, "origin_family": origin_family,
                            "record": {**row, "media_member": member}})
            except (OSError, MemoryError):
                raise  # Missing ranges and changed objects are acquisition failures.
            except Exception as exc:
                error = type(exc).__name__ + ": " + str(exc)
                counts["pdf_parse_failures"] += 1
                references.write({"schema": "media-pdf-reference-v1", "record_type": "rejection",
                    "source_id": source_id, "origin_family": origin_family,
                    "record": {"reason": "pdf_member_parse_error", "error": error,
                               "locator": member["locator"], "media_member": member}})
                counts["rejection_records"] += 1
            finally:
                if transport is not None:
                    transport._member_end = 0
            counts["processed_pdf_members"] += 1
            counts["references_before_merge"] += metadata.get("references_before_merge", 0)
            counts["references_after_merge"] += metadata.get("references_after_merge", 0)
            members.write({"member": info, "pdf_metadata": metadata, "error": error})
    finally:
        files["references"] = references.close()
        files["members"] = members.close()
    files["unique_hosts"] = _host_file(out / "unique-hosts.txt", hosts)
    comparison = None
    if baseline is not None:
        outside, comparison = subtract_baseline(hosts, baseline)
        comparison["declared_year"] = baseline_year
        files["outside_baseline_hosts"] = _host_file(out / "outside-baseline-hosts.txt", outside)
    return {"schema": "media-pdf-extraction-v1", "source_id": source_id, "origin_family": origin_family,
            "container": container, "directory": directory, "extraction_scope": "selected PDF first pages",
            "counts": {**dict(counts), "unique_hosts": len(hosts)}, "files": files,
            "baseline_comparison": comparison, "website_year_qualification": "not_performed",
            "new_eed": None, "member_originals_retained": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--local", type=Path)
    source.add_argument("--url")
    parser.add_argument("--source-url", help="original object URL for an existing local image; never fetched")
    parser.add_argument("--size", type=int)
    parser.add_argument("--cache", type=Path)
    parser.add_argument("--allow-network", action="store_true", help="fetch missing ranges; default reads an existing cache only")
    parser.add_argument("--allowed-host", action="append")
    parser.add_argument("--max-requests", type=int, help="optional user-selected cumulative cache request limit")
    parser.add_argument("--max-bytes", type=int, help="optional user-selected cumulative cache byte limit")
    parser.add_argument("--block-size", type=int, default=256 * 1024)
    parser.add_argument("--interval", type=float, default=4)
    parser.add_argument("--directory", default="/CATALOG/PUBFILES")
    parser.add_argument("--source-id", required=True)
    parser.add_argument("--origin-family", default="historical-directory-iso")
    parser.add_argument("--baseline", type=Path, help="existing annual exact-host text file; streamed once")
    parser.add_argument("--baseline-year", type=int, help="label for the supplied file, not an observation year")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.url and (args.size is None or args.size < 1):
        parser.error("--url requires the known full object --size")
    if args.url and not args.allow_network and args.cache is None:
        parser.error("offline range extraction requires --cache")
    args.out.mkdir(parents=True, exist_ok=False)
    cache = args.cache or args.out / "range-cache.sqlite"
    owned_cache = bool(args.url and args.allow_network and not cache.exists())
    container = {"url": args.url or args.source_url, "size": args.size if args.url else args.local.stat().st_size,
                 "coverage": "partial-container", "full_container_hash_verified": False}
    manifest = {"schema": "media-pdf-extraction-v1", "container": container,
                "source_id": args.source_id, "origin_family": args.origin_family,
                "directory": args.directory, "new_eed": None, "member_originals_retained": False}
    stream, reader, error = None, None, None
    lock = collector_lock(cache) if args.url and args.allow_network else nullcontext()
    with lock:
        try:
            stream = RangeReader(args.url, args.size, cache, max_requests=args.max_requests,
                max_bytes=args.max_bytes, block_size=args.block_size, interval=args.interval,
                allowed_hosts=args.allowed_host, cache_only=not args.allow_network) if args.url else args.local.open("rb")
            before = _local_identity(os.fstat(stream.fileno())) if args.local else None
            reader = ISOReader(stream)
            if isinstance(stream, RangeReader):
                container.update(etag=stream.meta("etag"), validator_url=stream.meta("validator_url"))
            else:
                container.update(local_path=str(args.local), identity=list(before), access_mode="local_selected_extents")
            manifest = extract_pdf_directory(reader, args.out, container=container, source_id=args.source_id,
                origin_family=args.origin_family, directory=args.directory,
                baseline=args.baseline, baseline_year=args.baseline_year)
            if args.local and before != _local_identity(args.local.stat()):
                raise MediaError("local image changed during selected-member extraction")
        except (Exception, KeyboardInterrupt) as exc:
            error = type(exc).__name__ + ": " + str(exc)
        finally:
            if isinstance(stream, RangeReader):
                receipt = stream.report()
                receipt.update(complete=error is None, error=error, requested_directory=args.directory,
                               source_id=args.source_id, extraction_scope="selected PDF first pages")
                _json(args.out / "range-receipt.json", receipt)
                manifest["range_receipt"] = {"path": "range-receipt.json",
                    "sha256": hashlib.sha256(canonical(receipt)).hexdigest(), "cost": receipt["cost"]}
            if reader is not None:
                reader.close()
            if stream is not None:
                stream.close()
            manifest.update(complete=error is None, error=error)
            if args.url:
                manifest["cache_disposition"] = "release_pending" if owned_cache and error is None else (
                    "retained_for_resume" if owned_cache else "preexisting_cache_preserved")
            _json(args.out / "extraction.json", manifest)
            if owned_cache and error is None:
                try:
                    for suffix in ("-wal", "-shm", ""):
                        Path(str(cache) + suffix).unlink(missing_ok=True)
                    manifest["cache_disposition"] = "released"
                except OSError as exc:
                    manifest["cache_disposition"] = "cleanup_failed"
                    manifest["cache_cleanup_error"] = str(exc)
                _json(args.out / "extraction.json", manifest)
    print(canonical({"complete": error is None, "counts": manifest.get("counts"), "error": error}).decode(), end="")
    return int(error is not None)


if __name__ == "__main__":
    raise SystemExit(main())
