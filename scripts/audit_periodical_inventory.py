"""Verify legacy local MDAPI bytes without opening a queue, a worker or a network connection."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import re
import sqlite3
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from urllib.parse import quote

from creeperman.d140 import native, ocr, periodical
from creeperman.d140.acquire import Stop
from creeperman.d140.common import MIB, decode, require, wire


_TOPIC = re.compile(
    r"\b(internet|world wide web|www|web|online|cyberspace)\b.{0,35}"
    r"\b(directories|directory|index|yellow pages|hotlist|sites|guide|resources|addresses|catalog|listings|links)\b"
    r"|\b(guide|directory|index|yellow pages|hotlist|resources|catalogue|catalog|listings|addresses|links)\b"
    r".{0,25}\b(internet|world wide web|www|web|online|cyberspace)\b"
    r"|(?:互联网|网络|网址|上网|因特网|网站).{0,15}(?:网址|指南|名录|目录|黄页|索引|网站|资源|导航)", re.I)


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _read(path, limit):
    require(not path.is_symlink() and path.is_file() and path.stat().st_size <= limit, "invalid_file")
    with path.open("rb") as source:
        raw = source.read(limit + 1)
    require(0 < len(raw) <= limit, "invalid_length")
    return raw


def _pair(root, item, selected):
    payload = _read(root / (item + ".ocr"), native.MAX_OCR)
    raw = _read(root / (item + ".ocr.json"), 8192)
    receipt = decode(raw)
    url = "https://archive.org/download/" + item + "/" + quote(selected["name"], safe="")
    require(receipt["url"] == url and receipt["bytes"] == len(payload) == int(selected["size"])
            and receipt["sha256"] == _sha(payload), "body_receipt_mismatch")
    for algo in ("sha1", "sha256", "md5"):
        if algo in selected:
            require(hashlib.new(algo, payload, usedforsecurity=False).hexdigest() == selected[algo],
                    "declared_digest_mismatch")
    return {"ocr_sha256": receipt["sha256"], "ocr_receipt_sha256": _sha(raw)}


def verify(root, item, consumed, paired=()):
    """A local digest receipt authenticates bytes, not current permission or a website year."""
    require(periodical._ITEM.fullmatch(item) and not item.endswith("."), "invalid_identifier")
    url = "https://archive.org/metadata/" + item
    receipt = _read(root / (item + ".meta.json"), 8192)
    expected = decode(receipt)
    path = root / (item + ".meta")
    require(expected.get("url") == url and expected.get("bytes") == path.stat().st_size
            and not path.is_symlink() and path.is_file(), "receipt_mismatch")
    if expected["bytes"] > 2 * MIB:
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        require(digest == expected["sha256"], "receipt_mismatch")
        return dict(id=item, status="oversize_metadata", sha256=digest, bytes=expected["bytes"],
                    receipt_sha256=_sha(receipt))
    raw = _read(path, 2 * MIB)
    digest = _sha(raw)
    require(expected["bytes"] == len(raw) and expected.get("sha256") == digest, "receipt_mismatch")
    doc = decode(raw)
    info = doc["metadata"]
    require(info.get("identifier") == item, "identifier_mismatch")
    identity = native.identity({"format": "periodical", "edition": {"id": item},
                                "source_url": url, "acquisition": {}})
    out = dict(id=item, object_identity=identity, bytes=len(raw), sha256=digest, receipt_sha256=_sha(receipt))
    if item.casefold() in consumed:
        return dict(out, status="legacy_body_seen")
    collections = info.get("collection", [])
    if isinstance(collections, str):
        collections = [collections]
    if (not isinstance(collections, list) or any(str(c).strip().lower() in
            ("inlibrary", "printdisabled", "sim_microfilm") for c in collections)
            or info.get("is_dark") or doc.get("is_dark") or doc.get("is_unavailable")
            or any(str(row.get("access-restricted-item", False)).lower() not in ("false", "0", "none")
                   for row in (doc, info))):
        return dict(out, status="unavailable_or_restricted")
    files = [f for f in doc["files"] if f.get("name", "").endswith("_djvu.txt") and not f.get("private")
             and not re.search(r"[/\\\x00-\x1f]", f["name"]) and 0 < int(f.get("size", 0)) < native.MAX_OCR
             and f.get("sha1")]
    if not files:
        return dict(out, status="no_public_ocr")
    selected = max(files, key=lambda f: int(f["size"]))
    if (sum(f["name"] == selected["name"] for f in doc["files"]) != 1
            or not re.fullmatch(r"[0-9a-f]{40}", selected["sha1"])):
        return dict(out, status="bad_ocr_binding")
    if not isinstance(stamp := info.get("date"), str) or not 0 < len(stamp) <= 128:
        return dict(out, status="missing_date")
    out.update(stamp=stamp, ocr_bytes=int(selected["size"]), ocr_sha1=selected["sha1"],
               directory_hint=bool(_TOPIC.search(str(info.get("title", ""))[:512])))
    if item.casefold() in paired:
        return dict(out, status="retained_pair", **_pair(root, item, selected))
    return dict(out, status="await_d112")


def _consumed(root, candidates):
    ledger = root / "source-ledger.sqlite3"
    wal = root / "source-ledger.sqlite3-wal"
    require(ledger.is_file() and not ledger.is_symlink(), "legacy issue ledger missing")
    # Never ignore an active WAL. The immutable URI is only for an offline
    # snapshot and avoids creating a shared-memory file on a read-only source.
    frozen = not wal.exists() or not wal.stat().st_size
    suffix = "?mode=ro&immutable=1" if frozen else "?mode=ro"
    before = ledger.stat()
    with closing(sqlite3.connect(ledger.resolve().as_uri() + suffix, uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        seen = {item.casefold() for item, in db.execute("SELECT id FROM issues") if item.casefold() in candidates}
        count = db.execute("SELECT count(*) FROM issues").fetchone()[0]
    if frozen:
        require((not wal.exists() or not wal.stat().st_size) and ledger.stat().st_mtime_ns == before.st_mtime_ns,
                "offline snapshot changed")
    return seen, count


def scan(root, destination):
    require(root.is_dir() and not destination.resolve().is_relative_to(root.resolve()), "separate output required")
    items, receipts, consumed, paired = [], 0, set(), set()
    with os.scandir(root) as entries:
        for entry in entries:
            name = entry.name
            if name.endswith(".meta"):
                items.append(name[:-5])
            elif name.endswith(".meta.json"):
                receipts += 1
            elif name.endswith(".ocr.json") or name.endswith(".ocr"):
                paired.add(name.removesuffix(".json").removesuffix(".ocr").casefold())
    if (root / "discovery").is_dir():
        with os.scandir(root / "discovery") as entries:
            for entry in entries:
                if entry.name.endswith((".ocr.jsonl.gz", ".urls.gz")):
                    consumed.add(entry.name.removesuffix(".ocr.jsonl.gz").removesuffix(".urls.gz").casefold())
    previous, old_issues = _consumed(root, {s.casefold() for s in items})
    consumed.update(previous)

    def classify(item):
        try:
            return verify(root, item, consumed, paired)
        except (OSError, ValueError, KeyError, IndexError, AttributeError, TypeError, RecursionError, OverflowError) as exc:
            return dict(id=item, status="invalid", error=type(exc).__name__)

    counts = Counter()
    keys, saved, complete = [], [], []
    digest = hashlib.sha256()
    destination.mkdir(parents=True, exist_ok=False)
    with (ThreadPoolExecutor(max_workers=4) as pool, (destination / "inventory.jsonl").open("xb") as manifest):
        for row in pool.map(classify, sorted(items)):
            raw = wire(row) + b"\n"
            manifest.write(raw)
            digest.update(raw)
            counts[row["status"]] += 1
            if row["status"] == "await_d112":
                keys.append(row["object_identity"])
                saved.append(row["id"])
            elif row["status"] == "retained_pair":
                complete.append(row["object_identity"])
                saved.append(row["id"])
    body = ("\n".join(sorted(set(keys))) + "\n").encode("ascii") if keys else b""
    pairs = ("\n".join(sorted(set(complete))) + "\n").encode("ascii") if complete else b""
    (destination / "lookup-keys.gz").write_bytes(gzip.compress(body, mtime=0))
    (destination / "pair-keys.gz").write_bytes(gzip.compress(pairs, mtime=0))
    (destination / "retained-ids.json").write_bytes(wire(saved))
    summary = dict(raw_files=len(items), receipt_files=receipts, legacy_issues=old_issues, statuses=counts,
                   inventory_sha256=digest.hexdigest(), keys_sha256=_sha(body), lookup_keys=len(set(keys)),
                   pair_keys_sha256=_sha(pairs), acquisition_requests=0, enqueued=0)
    (destination / "scan.json").write_bytes(wire(summary))
    return summary


def _candidate(root, row, current, labels):
    from audit_periodical_v2 import _preview

    edition = current["edition"]
    item = edition["id"]
    paired = row["status"] == "retained_pair"
    require(item == row["id"] and row == verify(root, item, set(), {item.casefold()} if paired else ()),
            "source changed since scan")
    metadata = _read(root / (item + ".meta"), 2 * MIB)
    v1, _ = _preview(edition, metadata, native.EDITION_V1, labels)
    v2, size = _preview(edition, metadata, native.version("periodical"), labels)
    receipt = current["paid"].get("metadata_saved") or {}
    saved = receipt.get("sha256")
    binding = "unproven" if not saved else "matched" if saved == row["sha256"] else "different"
    output = dict(current, retained=row, v1=v1, v2=v2, gcp_response_digest=binding, http_reuse_authorized=False)
    if v2 != "ocr_selected" or binding == "different":
        return dict(output, route="hold")
    require(size == row["ocr_bytes"], "selected OCR size changed")
    if not paired:
        return dict(output, route="existing_task_only")

    class OfflinePair:
        def read(self, url, target, maximum, *, exact, redirects):
            if exact:
                body = _read(root / (item + ".ocr"), maximum)
                require(_sha(body) == row["ocr_sha256"], "OCR changed since scan")
                target.write(body)
            else:
                target.write(metadata)
            return url, {}

    task = {"parser_version": native.version("periodical"), "edition": edition, "labels_sha256": labels[0],
            "source_url": "https://archive.org/metadata/" + item, "acquisition": {"limit": native.MAX_OCR},
            "input": {"bytes": size, "sha256": row["ocr_sha256"]}}
    try:
        fetched, _, proof = ocr.fetch(task, None, OfflinePair(), labels)
    except Stop as exc:
        return dict(output, route="hold", v2=exc.reason)
    ocr.verify_proof(task, {"input": task["input"], "url": proof["file"]["source_url"]}, proof)
    return dict(output, route="offline_pair_only")


def match(root, inventory, snapshot):
    """Only inspect existing, unread D112 work. No queue or accounting state is written."""
    remote = json.loads(snapshot.read_text(encoding="utf-8-sig"))
    summary = decode((inventory / "scan.json").read_bytes())
    require(remote["schema"] == "d140.read-only-unread.v1"
            and remote["keys_sha256"] in (summary["keys_sha256"], summary["pair_keys_sha256"]),
            "different lookup set")
    wanted = "retained_pair" if remote["keys_sha256"] == summary["pair_keys_sha256"] else "await_d112"
    tasks = {row["object_identity"]: row for row in remote["examples"]}
    require(len(tasks) == len(remote["examples"]) == remote["task_counts"].get("unread", 0),
            "missing or duplicate GCP tasks")
    digest = hashlib.sha256()
    labels = ocr.load_labels()
    entries = []
    with (inventory / "inventory.jsonl").open("rb") as source:
        for raw in source:
            digest.update(raw)
            row = decode(raw)
            if row["status"] == wanted and row["object_identity"] in tasks:
                entries.append(_candidate(root, row, tasks.pop(row["object_identity"]), labels))
    require(not tasks and digest.hexdigest() == summary["inventory_sha256"], "unmatched or changed inventory")
    entries.sort(key=lambda r: (r["route"] == "hold", r["route"] != "offline_pair_only",
                                not r["retained"]["directory_hint"], -r["priority"], r["task_id"]))
    return dict(schema="d140.periodical-inventory-match.v1", inventory_sha256=digest.hexdigest(),
                lookup_keys=remote["keys"], matched_identities=remote["matched_identities"],
                task_counts=remote["task_counts"], routes=Counter(r["route"] for r in entries),
                entries=entries, acquisition_requests=0, enqueued=0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("collector", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--unread", type=Path, help="read a GCP snapshot and print the matching inventory")
    args = parser.parse_args()
    result = (match(args.collector, args.destination, args.unread)
              if args.unread else scan(args.collector, args.destination))
    print(json.dumps(result, indent=2))
