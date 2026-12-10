"""One-way transfer of the exact CDXJ residual from a disk with a frozen baseline replica."""
import argparse
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import struct
import tempfile
import zlib

from .baseline_index import BaselineIndex
from .core import YEARS, audit_binding, canonical, sha
from .edge_transfer import MAX_SHARD, configure_residual, select_residual
from .local_batches import inventory
from .local_transfer import check_snapshot, current_snapshot
from .sources import parse_cdxj_line
from .store import Store, publish_new_file

MAGIC = b"CDXR\x01"
U32 = struct.Struct(">I")
BLANK, HIT, RESIDUAL, INVALID, OUTSIDE = range(5)
EOL = re.compile(rb"\r\n|[\r\n]")
MAX_HEADER = 8192
MAX_RAW = 3 * MAX_SHARD + MAX_HEADER + 16
MAX_WIRE = MAX_RAW + 65536
PACKET_NAME = re.compile(r"([0-9a-f]{64})\.cdxr\.gz\Z")


def _fingerprint(data):
    return hashlib.sha256(data).hexdigest()


def _identity(source_id, family):
    for value in (source_id, family):
        if not isinstance(value, str) or not 1 <= len(value.encode()) <= 512 or not value.strip() or not value.isprintable():
            raise ValueError("expected a bounded source ID and historical observation family")
        if "commoncrawl" in re.sub(r"[^a-z0-9]", "", value.lower()):
            raise ValueError("Common Crawl candidate corpus excluded")


def _binding(baseline, audit, model):
    binding, annual = audit_binding(audit, model)
    if baseline.name != binding["baseline_id"]:
        raise ValueError("baseline directory differs from the frozen authority")
    return binding["id"], annual


def _rows(data):
    """TextIO newline='' physical lines, including CR, CRLF and the unterminated final line."""
    start = 0
    for match in EOL.finditer(data):
        end = match.end()
        yield data[start:end]
        start = end
    if start < len(data):
        yield data[start:]


def _stat_id(stat):
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _read(path, limit):
    with path.open("rb") as f:
        before = os.fstat(f.fileno())
        if before.st_size > limit:
            raise ValueError("input exceeds byte limit")
        data = f.read(before.st_size + 1)
        after = os.fstat(f.fileno())
        if len(data) != before.st_size or _stat_id(before) != _stat_id(after) or _stat_id(after) != _stat_id(path.stat()):
            raise ValueError("source changed while reading")
    return data


def _publish(path, body):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        staged = Path(tmp) / "object"
        staged.write_bytes(body)
        try:
            publish_new_file(staged, path)
        except FileExistsError:
            if path.stat().st_size != len(body) or sha(path) != _fingerprint(body):
                raise ValueError(f"existing output differs: {path}") from None


def _counts(tags):
    return {"source_lines": len(tags), "blank_lines": tags.count(BLANK), "baseline_rows": tags.count(HIT),
            "residual_rows": tags.count(RESIDUAL), "rejected_rows": tags.count(INVALID) + tags.count(OUTSIDE)}


def _classify(raw, authority, source_id, family, opened, metrics=None):
    # Only valid records occupy the key->ordinals index. A run of blank or
    # malformed input uses one byte per physical line regardless of its length.
    tags = bytearray()
    positions = {}
    for ordinal, line in enumerate(_rows(raw), 1):
        try:
            text = line.decode("utf-8").strip()
            if not text:
                tags.append(BLANK)
                continue
            row = parse_cdxj_line(text, ordinal)
            year = row["observed_year"]
            if year not in YEARS:
                tags.append(OUTSIDE)
                continue
            positions.setdefault((year, row["hostname"]), []).append(ordinal - 1)
            tags.append(RESIDUAL)
        except (ValueError, KeyError, TypeError, AttributeError, RecursionError, OverflowError):
            tags.append(INVALID)

    for key in sorted(positions):
        if opened.contains(*key):
            for pos in positions[key]:
                tags[pos] = HIT
    opened.verify_sources()
    if metrics is not None:
        baseline_keys = sum(tags[ordinals[0]] == HIT for ordinals in positions.values())
        residual_keys = len(positions) - baseline_keys
        metrics.update(valid_host_years=len(positions), baseline_host_years=baseline_keys,
                       residual_host_years=residual_keys,
                       duplicate_residual_rows=tags.count(RESIDUAL) - residual_keys)
    header = {"schema": "disk-cdxj-residual-v1", "authority": authority, "source_id": source_id,
              "origin_family": family, "source_ref": {"bytes": len(raw), "sha256": _fingerprint(raw)},
              "counts": _counts(tags)}
    return _encode_packet(raw, header, tags), header


def _encode_packet(raw, header, tags):
    manifest = canonical(header)
    body = bytearray(MAGIC + U32.pack(len(manifest)) + manifest)
    body.extend(tags)
    if header["counts"]["residual_rows"]:
        for tag, line in zip(tags, _rows(raw), strict=True):
            if tag == RESIDUAL:
                body.extend(U32.pack(len(line)))
                body.extend(line)
    # GzipFile writes the portable OS=255 header, including on Python 3.11/3.12.
    stream = io.BytesIO()
    with gzip.GzipFile(fileobj=stream, mode="wb", compresslevel=6, mtime=0) as encoder:
        encoder.write(body)
    return stream.getvalue()


def _encode_shard(shard, authority, source_id, origin_family, opened, metrics=None):
    if shard.suffix.lower() == ".gz":
        raise ValueError("select a plain CDXJ shard")
    original = _stat_id(shard.stat())
    packet = _classify(_read(shard, MAX_SHARD), authority, source_id, origin_family, opened, metrics)
    if _stat_id(shard.stat()) != original:
        raise ValueError("shard changed during membership checks")
    return packet


def pack(shard, baseline, audit, model, index_dir, source_id, origin_family, out):
    _identity(source_id, origin_family)
    authority, annual = _binding(baseline, audit, model)
    metrics = {}
    with BaselineIndex(baseline, annual, index_dir) as opened:
        data, header = _encode_shard(shard, authority, source_id, origin_family, opened, metrics)
    _publish(out, data)
    return {**header, "packet_sha256": _fingerprint(data), "packet_bytes": len(data), "host_year_counts": metrics}


def pack_directory(directory, baseline, audit, model, index_dir, source_id, origin_family, out):
    _identity(source_id, origin_family)
    authority, annual = _binding(baseline, audit, model)
    totals = _counts(b"")
    files = inventory(directory)
    packets = {}
    with BaselineIndex(baseline, annual, index_dir) as opened:
        for name, *_ in files:
            data, header = _encode_shard(directory / name, authority, source_id, origin_family, opened)
            digest = _fingerprint(data)
            if digest in packets:
                continue
            _publish(out / (digest + ".cdxr.gz"), data)
            packets[digest] = len(data)
            for k, n in header["counts"].items():
                totals[k] += n
    if inventory(directory) != files:
        raise ValueError("CDXJ inventory changed during disk scan")
    return {"authority": authority, "shards": len(files), "unique_packets": len(packets),
            "packet_bytes": sum(packets.values()), "counts": totals, "index_metrics": opened.metrics}


def _unpack(wire):
    inflate = zlib.decompressobj(wbits=31)
    try:
        raw = inflate.decompress(wire, MAX_RAW + 1)
    except zlib.error as exc:
        raise ValueError("invalid residual gzip packet") from exc
    if len(raw) > MAX_RAW or not inflate.eof or inflate.unused_data or not raw.startswith(MAGIC):
        raise ValueError("oversized, incomplete or invalid residual packet")
    pos = len(MAGIC)
    if len(raw) < pos + U32.size:
        raise ValueError("missing residual packet header")
    n, = U32.unpack_from(raw, pos)
    pos += U32.size
    if n > MAX_HEADER:
        raise ValueError("invalid residual packet header length")
    header = json.loads(raw[pos:pos+n])
    pos += n
    if (not isinstance(header, dict) or set(header) != {"schema", "authority", "source_id", "origin_family", "source_ref", "counts"}
            or header["schema"] != "disk-cdxj-residual-v1"):
        raise ValueError("unexpected residual schema")
    _identity(header["source_id"], header["origin_family"])
    ref = header["source_ref"]
    if not isinstance(ref, dict) or set(ref) != {"sha256", "bytes"} or not isinstance(ref["sha256"], str):
        raise ValueError("invalid shard reference")
    Store.check_ref(ref)
    if ref["bytes"] > MAX_SHARD:
        raise ValueError("shard exceeds bound")
    counts = header["counts"]
    if not isinstance(counts, dict) or type(counts.get("source_lines")) is not int or not 0 <= counts["source_lines"] <= ref["bytes"]:
        raise ValueError("invalid physical line count")
    n = counts["source_lines"]
    tags = raw[pos:pos+n]
    pos += n
    if (len(tags) != n or max(tags, default=0) > OUTSIDE or counts != _counts(tags)
            or any(type(v) is not int for v in counts.values())):
        raise ValueError("invalid residual disposition counts")
    return header, tags, memoryview(raw)[pos:]


def _witnesses(tags, payload, ref):
    pos = original_bytes = 0
    full = hashlib.sha256() if tags.count(RESIDUAL) == len(tags) else None
    for ordinal, tag in enumerate(tags, 1):
        if tag != RESIDUAL:
            continue
        if len(payload) - pos < U32.size:
            raise ValueError("truncated row frame")
        size, = U32.unpack_from(payload, pos)
        pos += U32.size
        if size == 0 or size > len(payload) - pos or original_bytes + size > ref["bytes"]:
            raise ValueError("invalid row frame size")
        line = bytes(payload[pos:pos+size])
        pos += size
        original_bytes += size
        if full is not None:
            full.update(line)
        term = EOL.search(line)
        if (term and term.end() != size) or (not term and ordinal != len(tags)):
            raise ValueError("invalid original row terminator")
        row = parse_cdxj_line(line.decode("utf-8").strip(), ordinal)
        if row["observed_year"] not in YEARS:
            raise ValueError("shipped candidate outside core years")
        yield ordinal, line, row
    if pos != len(payload) or original_bytes + len(tags) - tags.count(RESIDUAL) > ref["bytes"]:
        raise ValueError("unaccounted row bytes")
    if full is not None and (original_bytes != ref["bytes"] or full.hexdigest() != ref["sha256"]):
        raise ValueError("fully disclosed shard differs from its source reference")


def _quarantine(tags, path, source_ref):
    # Consecutive identical reasons share a locator interval.
    with path.open("wb") as out:
        start = 0
        while start < len(tags):
            tag = tags[start]
            end = start + 1
            while end < len(tags) and tags[end] == tag:
                end += 1
            if tag in (INVALID, OUTSIDE):
                out.write(canonical({"source_ref": source_ref, "first_line": start + 1, "last_line": end,
                                     "reason": "malformed_cdxj" if tag == INVALID else "outside_core_years"}))
            start = end


def _view_result(receipt, dest, store):
    # Older immutable receipts already contain the exact key count. Expose its
    # unit without rewriting the original receipt or treating raw rows as gains.
    pending_keys = receipt.get("pending_host_years", receipt["pending_keys"])
    return {**receipt, "pending_host_years": pending_keys,
            "duplicate_pending_rows": receipt["pending_rows"] - pending_keys,
            "qualified_new_host_years": None,
            "pending_path": str(dest / "pending.jsonl"), "receipt_path": str(dest / "receipt.json"),
            "packet_path": str(store.path / store.key(receipt["packet_ref"]))}


def _existing_view(dest, ref, snapshot):
    body = _read(dest / "receipt.json", MAX_HEADER * 2)
    if _read(dest / "receipt.sha256", 64) != _fingerprint(body).encode("ascii"):
        raise ValueError("saved receipt checksum mismatch")
    receipt = json.loads(body)
    if (receipt["schema"] != "disk-cdxj-ack-v1" or receipt["packet_ref"] != ref
            or receipt["reviewed_sha256"] != snapshot["reviewed_sha256"] or receipt["authority"] != snapshot["authority"]
            or sha(dest / "pending.jsonl") != receipt["pending_sha256"]
            or sha(dest / "quarantine.jsonl") != receipt["quarantine_sha256"]):
        raise ValueError("saved review view differs from its receipt")
    return receipt


def _admit(packet, config, out, expect_sha256):
    wire = _read(packet, MAX_WIRE)
    digest = _fingerprint(wire)
    if expect_sha256 is not None and expect_sha256 != digest:
        raise ValueError("packet fingerprint differs from sender receipt")
    snapshot, ledger = current_snapshot(config)
    store = Store(str(Path(config["state"]) / "store"))
    packet_ref = {"sha256": digest, "bytes": len(wire)}
    dest = out / digest / snapshot["reviewed_sha256"]
    if dest.is_dir():
        receipt = _existing_view(dest, packet_ref, snapshot)
        store.put_bytes(wire)
        check_snapshot(config, snapshot)
        return _view_result(receipt, dest, store), True

    import duckdb

    header, tags, payload = _unpack(wire)
    if header["authority"] != snapshot["authority"]:
        raise ValueError("packet belongs to a different baseline authority")
    ref = header["source_ref"]
    keys = {(r["observed_year"], r["hostname"]) for _, _, r in _witnesses(tags, payload, ref)}
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
        staging = Path(tmp) / "view"
        staging.mkdir()
        with duckdb.connect() as db:
            configure_residual(db, tmp)
            db.execute("CREATE TEMP TABLE targets(year INTEGER,hostname VARCHAR)")
            if keys:
                ordered = sorted(keys)
                db.execute("INSERT INTO targets SELECT unnest(?::INTEGER[]),unnest(?::VARCHAR[])",
                           [[year for year, _ in ordered], [host for _, host in ordered]])
            actual = select_residual(db, Path(config["baseline"]), Path(config["audit"]), Path(config["model"]), ledger,
                                     baseline_index=Path(config["state"]) / "baseline-index", configured=True)
            if actual != snapshot or db.execute("SELECT count(*) FROM hits").fetchone()[0]:
                raise ValueError("packet residual or central snapshot does not match its authority")
            wanted = set(db.execute("SELECT year,hostname FROM residual").fetchall())
        pending = 0
        with (staging / "pending.jsonl").open("wb") as output:
            for ordinal, line, row in _witnesses(tags, payload, ref):
                if (row["observed_year"], row["hostname"]) in wanted:
                    pending += 1
                    output.write(canonical({**row, "source_id": header["source_id"], "origin_family": header["origin_family"],
                        "source_ref":ref, "source_sha256":ref["sha256"], "record_line":ordinal,
                        "replica_packet_ref":packet_ref, "raw_record_sha256":_fingerprint(line),
                        "validation_status":"pending_review"}))
        _quarantine(tags, staging / "quarantine.jsonl", ref)
        receipt = {**header, "schema":"disk-cdxj-ack-v1", "packet_ref":packet_ref,
                   "reviewed_sha256": snapshot["reviewed_sha256"], "pending_rows":pending,
                   "reviewed_rows":header["counts"]["residual_rows"] - pending, "pending_keys":len(wanted),
                   "residual_host_years":len(keys), "pending_host_years":len(wanted),
                   "already_reviewed_host_years":len(keys) - len(wanted),
                   "duplicate_pending_rows":pending - len(wanted), "qualified_new_host_years":None,
                   "pending_sha256":sha(staging / "pending.jsonl"), "quarantine_sha256":sha(staging / "quarantine.jsonl"),
                   "qualified_new_eed":None}
        body = canonical(receipt)
        (staging / "receipt.json").write_bytes(body)
        (staging / "receipt.sha256").write_bytes(_fingerprint(body).encode("ascii"))
        store.put_bytes(wire)
        check_snapshot(config, snapshot)
        try:
            staging.rename(dest)
        except OSError:
            if not dest.is_dir() or _existing_view(dest, packet_ref, snapshot) != receipt:
                raise
    return _view_result(receipt, dest, store), False


def accept(packet, config, out, *, expect_sha256=None):
    result, _ = _admit(packet, config, out, expect_sha256)
    return result


def accept_directory(directory, config, out):
    report = {"processed": 0, "accepted": 0, "reused": 0, "failed": 0, "errors": []}
    # Directory entries arrive incrementally. A damaged object should not strand
    # any other sources received while the producer was online.
    with os.scandir(directory) as entries:
        for entry in entries:
            match = PACKET_NAME.fullmatch(entry.name)
            if match is None:
                continue
            report["processed"] += 1
            try:
                if not entry.is_file(follow_symlinks=False):
                    raise ValueError("expected a regular packet file")
                _, reused = _admit(Path(entry.path), config, out, match.group(1))
            except Exception as exc:
                report["failed"] += 1
                if len(report["errors"]) < 32:
                    report["errors"].append({"packet": entry.name, "error": str(exc)})
            else:
                report["reused" if reused else "accepted"] += 1
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("prepare", "pack", "pack-directory"):
        sub = actions.add_parser(action)
        for name in ("baseline", "audit", "model", "index-dir"):
            sub.add_argument("--" + name, type=Path, required=True)
        if action != "prepare":
            sub.add_argument("--shard" if action == "pack" else "--directory", type=Path, required=True)
            sub.add_argument("--source-id", required=True)
            sub.add_argument("--origin-family", required=True)
            sub.add_argument("--out", type=Path, required=True)
    for action in ("accept", "accept-directory"):
        hub = actions.add_parser(action)
        hub.add_argument("--config", type=Path, required=True)
        hub.add_argument("--out", type=Path, required=True)
        if action == "accept":
            hub.add_argument("--packet", type=Path, required=True)
            hub.add_argument("--expect-sha256")
        else:
            hub.add_argument("--directory", type=Path, required=True)
    args = vars(parser.parse_args(argv))
    action = args.pop("action")
    if action in ("accept", "accept-directory"):
        args["config"] = json.loads(args["config"].read_bytes())
        report = (accept if action == "accept" else accept_directory)(**args)
    elif action == "prepare":
        authority, annual = _binding(args["baseline"], args["audit"], args["model"])
        with BaselineIndex(args["baseline"], annual, args["index_dir"]) as opened:
            report = {"authority":authority, "index_metrics":opened.metrics}
    else:
        report = (pack if action == "pack" else pack_directory)(**args)
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return int(bool(report.get("failed")))


if __name__ == "__main__":
    raise SystemExit(main())
