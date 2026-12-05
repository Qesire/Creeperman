"""Recover explicitly selected WinHelp/MediaView members from ISO ranges.

No whole-image or member copy is made. Results are an undated reference
inventory, with exact topic and member positions; local annual-baseline
screening does not qualify website years or settle net EED.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import nullcontext
import hashlib
import os
from pathlib import Path

from .core import canonical
from .locking import collector_lock
from .media_pdf import _Output, _host_file, _json, subtract_baseline
from .media_reader import ISOReader, MediaError, RangeReader, _local_identity
from .source_help import help_records


def extract_help_members(reader, out, *, container, source_id, origin_family,
                         member_paths, baseline=None, baseline_year=None):
    """Read only named member streams, retaining decoded evidence and receipts."""
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    selected = sorted((reader.member_info(path) for path in dict.fromkeys(member_paths)),
                      key=lambda entry: (entry["byte_offset"], entry["member_path"]))
    references, members = _Output(out / "references.jsonl"), _Output(out / "members.jsonl")
    counts, hosts, files = Counter(selected_help_members=len(selected)), set(), {}
    try:
        for info in selected:
            member = {**info, "container_source_url": container.get("url"),
                      "container_identity": container,
                      "locator": "iso:iso_path:" + info["member_path"]}
            task = {"source_id": source_id, "origin_family": origin_family,
                    "source_url": "", "container_source_url": container.get("url"),
                    "record_locator": member["locator"], "media_member": member}
            metadata, error = {}, None

            def progress(phase, values):
                if "help_metadata" in values:
                    metadata.update(values["help_metadata"])

            try:
                with reader.open_file(info["member_path"]) as stream:
                    for kind, row in help_records(stream, task, progress):
                        counts[kind + "_records"] += 1
                        if kind == "observation":
                            hosts.add(row["hostname"])
                        references.write({"schema": "media-help-reference-v1", "record_type": kind,
                            "source_id": source_id, "origin_family": origin_family,
                            "record": {**row, "media_member": member}})
            except (OSError, MemoryError):
                raise
            except Exception as exc:
                error = type(exc).__name__ + ": " + str(exc)
                counts["help_parse_failures"] += 1
                references.write({"schema": "media-help-reference-v1", "record_type": "rejection",
                    "source_id": source_id, "origin_family": origin_family,
                    "record": {"reason": "winhelp_member_parse_error", "error": error,
                               "locator": member["locator"], "media_member": member}})
                counts["rejection_records"] += 1
            counts["processed_help_members"] += 1
            counts["topic_headers"] += metadata.get("topic_headers", 0)
            counts["topic_records"] += metadata.get("records", 0)
            members.write({"member": info, "help_metadata": metadata,
                           "complete": error is None, "error": error})
    finally:
        files["references"] = references.close()
        files["members"] = members.close()
    files["unique_hosts"] = _host_file(out / "unique-hosts.txt", hosts)
    comparison = None
    if baseline is not None:
        outside, comparison = subtract_baseline(hosts, baseline)
        comparison["declared_year"] = baseline_year
        files["outside_baseline_hosts"] = _host_file(out / "outside-baseline-hosts.txt", outside)
    return {"schema": "media-help-extraction-v1", "source_id": source_id, "origin_family": origin_family,
            "container": container, "requested_members": list(dict.fromkeys(member_paths)),
            "extraction_scope": "explicit members; linked WinHelp/MediaView display-text records",
            "counts": {**dict(counts), "unique_hosts": len(hosts)}, "files": files,
            "baseline_comparison": comparison, "website_year_qualification": "not_performed",
            "new_eed": None, "member_originals_retained": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--local", type=Path)
    source.add_argument("--url")
    parser.add_argument("--source-url", help="exact original URL for a local image; never fetched")
    parser.add_argument("--size", type=int)
    parser.add_argument("--member", action="append", required=True,
                        help="exact ISO member path, including ;version where present; repeat for additional members")
    parser.add_argument("--cache", type=Path)
    parser.add_argument("--allow-network", action="store_true", help="fetch missing ranges; default reads an existing cache only")
    parser.add_argument("--allowed-host", action="append")
    parser.add_argument("--max-requests", type=int, help="optional user-selected cumulative cache request limit")
    parser.add_argument("--max-bytes", type=int, help="optional user-selected cumulative cache byte limit")
    parser.add_argument("--block-size", type=int, default=256 * 1024)
    parser.add_argument("--interval", type=float, default=4)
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
    manifest = {"schema": "media-help-extraction-v1", "container": container,
                "source_id": args.source_id, "origin_family": args.origin_family,
                "requested_members": args.member, "new_eed": None, "member_originals_retained": False}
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
            manifest = extract_help_members(reader, args.out, container=container, source_id=args.source_id,
                origin_family=args.origin_family, member_paths=args.member,
                baseline=args.baseline, baseline_year=args.baseline_year)
            if args.local and before != _local_identity(args.local.stat()):
                raise MediaError("local image changed during selected-member extraction")
        except (Exception, KeyboardInterrupt) as exc:
            error = type(exc).__name__ + ": " + str(exc)
        finally:
            complete = error is None and not manifest.get("counts", {}).get("help_parse_failures")
            if isinstance(stream, RangeReader):
                receipt = stream.report()
                receipt.update(complete=complete, error=error, requested_members=args.member,
                               source_id=args.source_id, extraction_scope="explicit WinHelp/MediaView member streams")
                _json(args.out / "range-receipt.json", receipt)
                manifest["range_receipt"] = {"path": "range-receipt.json",
                    "sha256": hashlib.sha256(canonical(receipt)).hexdigest(), "cost": receipt["cost"]}
            if reader is not None:
                reader.close()
            if stream is not None:
                stream.close()
            manifest.update(complete=bool(complete), error=error)
            if args.url:
                manifest["cache_disposition"] = "release_pending" if owned_cache and error is None else (
                    "retained_for_resume" if owned_cache else "preexisting_cache_preserved")
            _json(args.out / "extraction.json", manifest)
            # A parsed/rejected member needs its durable evidence and failure
            # receipt, not a permanent raw copy. Interrupted acquisition keeps
            # its owned cache for resumption; pre-existing caches remain owned
            # by their caller.
            if owned_cache and error is None:
                try:
                    for suffix in ("-wal", "-shm", ""):
                        Path(str(cache) + suffix).unlink(missing_ok=True)
                    manifest["cache_disposition"] = "released"
                except OSError as exc:
                    manifest["cache_disposition"] = "cleanup_failed"
                    manifest["cache_cleanup_error"] = str(exc)
                _json(args.out / "extraction.json", manifest)
    print(canonical({"complete": manifest["complete"], "counts": manifest.get("counts"), "error": error}).decode(), end="")
    return int(not manifest["complete"])


if __name__ == "__main__":
    raise SystemExit(main())
