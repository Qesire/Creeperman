"""Produce Komputer issue evidence from two verified, cached ISO members."""
from __future__ import annotations

import argparse
import io
import sys
from urllib.parse import urlsplit

from .core import canonical
from .media_reader import ISOReader, RangeReader, sha256
from .source_execution import _member_parsed

KOMPUTER = {
    "source_url": "https://archive.org/download/komputer_for_alla_cds_year_1997/Internet%20CD.iso",
    "object_bytes": 676818944,
    "declared_sha1": "b1c5bf1bdd6212d6521ca3110066ac6adec142d7",
    "etag": '"567dcb33-28577000"',
    "publisher": {
        "path": "/K_DISK/K.INI;1", "byte_offset": 249856, "bytes": 4603,
        "sha256": "deda88496724599cc712da898f4220eebbca2cd1f8beb5ca88c4e40a801626af",
    },
    "directory": {
        "path": "/WEB/ONLINE1.HTM;1", "byte_offset": 354304, "bytes": 42879,
        "sha256": "db82729cd121c3e0897aa5b4422054c08615ba83602574d7f2580699d5380c9a",
    },
}
_IMPRINT = {6: "Group=Komputer för alla augusti 97", 104: "Titel = Komputer för alla, augusti 1997"}


def _member(reader, expected):
    path = expected["path"]
    info = reader.member_info(path)
    if any(info[key] != expected[key] for key in ("byte_offset", "bytes")):
        raise ValueError("ISO directory locator differs from the witnessed member: " + path)
    raw = reader.read_file(path, max_bytes=expected["bytes"])
    if sha256(raw) != expected["sha256"]:
        raise ValueError("ISO member differs from the witnessed digest: " + path)
    return raw, {**info, "sha256": expected["sha256"], "locator": "iso:iso_path:" + path}


def _inspect(cache, source, *, block_size):
    with RangeReader(source["source_url"], source["object_bytes"], cache,
                     block_size=block_size, cache_only=True) as ranges:
        validator = ranges.meta("validator_url")
        if ranges.meta("etag") != source["etag"] or not validator:
            raise ValueError("range cache does not identify the witnessed ISO representation")
        iso = ISOReader(ranges)
        ini, publisher = _member(iso, source["publisher"])
        html, directory = _member(iso, source["directory"])
    lines = ini.decode("cp1252").splitlines()
    if any(len(lines) < line or lines[line - 1].strip() != text for line, text in _IMPRINT.items()):
        raise ValueError("publisher issue assertions differ from the reviewed configuration")
    candidates = []
    task = {"format": "html", "charset": "cp1252", "source_url": "",
            "record_locator": directory["locator"]}
    with io.BytesIO(html) as body:
        for kind, row in _member_parsed(body, task, lambda *args: None):
            if (kind == "observation" and row.get("tag") == "a" and row.get("attribute") == "href"
                    and urlsplit(row["raw_reference"].strip()).scheme.lower() in ("http", "https")):
                candidates.append(row)
    return {
        "schema": "source-member-evidence-v1", "status": "member_review_candidates",
        "source": {"url": source["source_url"], "bytes": source["object_bytes"], "etag": source["etag"],
                   "validator_url": validator, "declared_sha1": source["declared_sha1"],
                   "coverage": "selected_iso_members"},
        "publisher": {**publisher, "issue_year": 1997, "issue_month": 8,
                      "date_subject": "publisher_issue",
                      "witnesses": [{"locator": f"{publisher['locator']}:line:{i}", "text": text}
                                    for i, text in _IMPRINT.items()]},
        "directory": directory, "candidates": candidates, "candidate_count": len(candidates),
        "selected_member_bytes": len(ini) + len(html), "http_requests": 0,
        "qualified_new_host_years": None, "qualified_new_eed": None,
    }


def komputer_evidence(cache, *, block_size=256 * 1024):
    return _inspect(cache, KOMPUTER, block_size=block_size)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", required=True, help="existing byte-range cache populated for the witnessed ISO")
    parser.add_argument("--block-size", type=int, default=256 * 1024)
    args = parser.parse_args(argv)
    sys.stdout.buffer.write(canonical(komputer_evidence(args.cache, block_size=args.block_size)))


if __name__ == "__main__":
    main()
