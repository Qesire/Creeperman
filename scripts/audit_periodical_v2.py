"""Replay D112 edition metadata offline. Stop before any OCR body request."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter
from pathlib import Path

from creeperman.d140 import native, ocr
from creeperman.d140.acquire import Stop
from creeperman.d140.common import MIB, require


class _Selected(Exception):
    pass


def _preview(edition, raw, version, labels):
    source = "https://archive.org/metadata/" + edition["id"]

    class Replay:
        def read(self, url, target, maximum, *, exact, redirects):
            if exact and redirects:
                raise _Selected(maximum)
            require(url == source and len(raw) <= maximum, "unexpected metadata request")
            target.write(raw)
            return url, {}

    task = {"parser_version": version, "edition": edition, "labels_sha256": labels[0],
            "source_url": source, "acquisition": {"limit": native.MAX_OCR}, "input": {"bytes": None}}
    try:
        ocr.fetch(task, None, Replay(), labels)
    except _Selected as found:
        return "ocr_selected", found.args[0]
    except Stop as stop:
        return stop.reason, 0
    raise AssertionError("replay must end before body transfer")


def audit(snapshot, metadata):
    """Read a sample of {edition: <D112 witness>} entries, never its URLs."""
    sample = json.loads(snapshot.read_text(encoding="utf-8-sig"))
    rows = sample["examples"] if isinstance(sample, dict) else sample
    versions = native.versions(["periodical"])
    totals = {key: Counter() for key in versions}
    sizes, transitions, missing = Counter(), Counter(), 0
    digest = hashlib.sha256()
    labels = ocr.load_labels()
    for row in rows:
        edition = row["edition"]
        item = edition["id"]
        require(re.fullmatch(r"[A-Za-z0-9_.-]+", item) and not item.endswith("."), "unsafe edition name")
        path = metadata / (item + ".json")
        if not path.is_file():
            missing += 1
            continue
        require(not path.is_symlink() and path.stat().st_size <= 2 * MIB, "invalid metadata file")
        raw = path.read_bytes()
        digest.update(hashlib.sha256(raw).digest())
        reason, selected = {}, {}
        for key, version in versions.items():
            reason[key], selected[key] = _preview(edition, raw, version, labels)
            totals[key][reason[key]] += 1
            sizes[key] += selected[key]
        if reason["periodical-v2"] == "ocr_selected":
            transitions[reason["periodical"]] += selected["periodical-v2"]
    return dict(scope="metadata_only", examples=len(rows), missing=missing, versions=versions,
                snapshot_sha256=hashlib.sha256(snapshot.read_bytes()).hexdigest(),
                ordered_metadata_digest=digest.hexdigest(), counts=totals,
                declared_ocr_bytes=sizes, v2_declared_bytes_by_v1_reason=transitions)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("metadata", type=Path)
    args = parser.parse_args()
    print(json.dumps(audit(args.snapshot, args.metadata), indent=2, sort_keys=True))
