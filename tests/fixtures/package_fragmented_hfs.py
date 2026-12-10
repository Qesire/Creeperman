"""Verify a DiskArc-generated synthetic image with machfs==1.3 and package it.

Usage: python tests/fixtures/package_fragmented_hfs.py path/to/fragmented.hfs
"""
import base64
import hashlib
import json
from pathlib import Path
import sys
import zlib

import machfs
import machfs.main


raw = Path(sys.argv[1]).read_bytes()
fragments = {}
original = machfs.main._get_every_extent
def trace(nblocks, first, cnid, overflow, fork):
    extents = list(original(nblocks, first, cnid, overflow, fork))
    fragments[f"{cnid}:{fork}"] = extents
    return extents
machfs.main._get_every_extent = trace
volume = machfs.Volume()
volume.read(raw)
data = b"".join(f"chunk-{index:02} https://fragment-{index:02}.example.org/\r".ljust(2048).encode("ascii")
                for index in range(64))
resource = b"".join(bytes([index]) * 2048 for index in range(64))
assert volume["Fragmented"].data == data and volume["Fragmented"].rsrc == resource
assert len(fragments["16:data"]) > 3 and len(fragments["16:rsrc"]) > 3
fixture = {"schema": "synthetic-classic-hfs-fragmented-v1",
           "generator": "DiskArc 47f2729533f6ca0360f31cd663d646aa07338c8b; hfs_fragmented/Program.cs",
           "independent_verifier": "machfs==1.3; both complete forks compared to constructed expected bytes",
           "provenance": "Invented synthetic contents; no collected source data.",
           "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw), "extents": fragments,
           "zlib_base64": base64.b64encode(zlib.compress(raw, 9)).decode("ascii"),
           "data_sha256": hashlib.sha256(data).hexdigest(),
           "resource_sha256": hashlib.sha256(resource).hexdigest()}
Path(__file__).with_name("classic_hfs_fragmented.json").write_text(json.dumps(fixture, indent=2) + "\n", encoding="utf-8")
