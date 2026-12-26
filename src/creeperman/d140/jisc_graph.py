"""One-pass, authority-side selection from the retained UKWA host-link graph.

Bind the acquisition hash to the compressed stream, and positions to the
decompressed TSV. The original remains with the operator. No worker can
issue a proof or use an attachment as its own independent certificate.
"""
from __future__ import annotations

import gzip
import hashlib
import io
from pathlib import Path
import zlib

from ..core import YEARS
from ..extract import extract
from . import custodian_rules as rules
from .common import MIB, fingerprint, integer, require

SCHEMA = "d140.jisc-extraction.v1"
MAX_ROW = 4096


class _DigestReader:
    def __init__(self, stream):
        self.stream = stream
        self.sha = hashlib.sha256()

    def read(self, n):
        data = self.stream.read(n)
        self.sha.update(data)
        return data


def _certificate(receipt, proof):
    return dict(schema=SCHEMA, extractor=rules.JISC_VERSION, url=receipt["url"],
                input_sha256=receipt["sha256"], input_bytes=receipt["bytes"], proof_sha256=fingerprint(proof))


def _parse(raw):
    if not raw or len(raw) > MAX_ROW or b"\r" in raw.removesuffix(b"\r\n") or b"\n" in raw[:-1]:
        return {}
    try:
        return {item["graph_role"]: item for item, error in extract(None, "jisc", stream=io.BytesIO(raw))
                if not error and item and item["observed_year"] in YEARS}
    except UnicodeDecodeError:
        return {}


def selected_rows(path, receipt, wanted):
    rules.jisc_source(receipt["url"])
    path = Path(path)
    require(not path.is_symlink() and path.is_file() and path.stat().st_size == receipt["bytes"],
            "wrong retained JISC file")
    missing = {(str(year).encode(), name.encode("ascii")) for name, year in wanted}
    require(missing, "no selected JISC keys")
    years = {k[0] for k in missing}
    rows, offset, line = [], 0, 0
    with path.open("rb") as stream:
        reader = _DigestReader(stream)
        try:
            with gzip.GzipFile(fileobj=reader, mode="rb") as gz, io.BufferedReader(gz, MIB) as data:
                while missing:
                    raw = data.readline(MAX_ROW + 1)
                    if not raw:
                        break
                    require(len(raw) <= MAX_ROW and b"\r" not in raw.removesuffix(b"\r\n"), "invalid JISC row bounds")
                    line += 1
                    start, offset = offset, offset + len(raw)
                    # Only materialize native graph observations for plausible matches.
                    if raw.isascii():
                        fields = raw.split(b"|", 2)
                        if len(fields) != 3:
                            continue
                        year = fields[0].strip()
                        if year not in years:
                            if len(year) == 4 and year.isdigit():
                                continue
                            try:
                                year = str(int(year)).encode()
                            except ValueError:
                                continue
                        if ((year, fields[1].strip().lower()) not in missing
                                and (year, fields[2].partition(b"\t")[0].strip().lower()) not in missing):
                            continue
                    roles = []
                    for role, item in _parse(raw).items():
                        key = str(item["observed_year"]).encode(), item["hostname"].encode("ascii")
                        if key in missing:
                            missing.remove(key)
                            roles.append(role)
                    if roles:
                        rows.append(dict(line=line, offset=start, roles=roles, raw=raw.hex()))
                # Read through all gzip trailers even for a hit in the first line.
                # Buffered chunks avoid decoding billions of irrelevant later edges.
                while chunk := data.read(MIB):
                    offset += len(chunk)
        except (EOFError, gzip.BadGzipFile, zlib.error) as error:
            raise ValueError("corrupt JISC gzip") from error
        require(stream.tell() == receipt["bytes"] and reader.sha.hexdigest() == receipt["sha256"],
                "JISC retrieval digest mismatch")
    require(not missing, "selected JISC endpoints not present")
    proof = dict(rows=rows, expanded=offset)
    return proof, _certificate(receipt, proof)


def _records(proof):
    end = previous = 0
    expanded = integer(proof["expanded"], 1)
    for row in proof["rows"]:
        require(set(row) == {"line", "offset", "raw", "roles"} and isinstance(row["raw"], str)
                and 0 < len(row["raw"]) <= 2 * MAX_ROW, "invalid selected JISC row")
        line = integer(row["line"], previous + 1)
        start = integer(row["offset"], end + line - previous - 1)
        raw = bytes.fromhex(row["raw"])
        previous_end, end = end, start + len(raw)
        require((line != previous + 1 or start == previous_end)
                and end <= expanded and (raw.endswith(b"\n") or end == expanded) and raw.hex() == row["raw"],
                "invalid JISC location")
        previous = line
        fields = _parse(raw)
        require(row["roles"] in (["source"], ["target"], ["source", "target"]) and len(fields) == 2,
                "invalid selected graph role or record")
        for role in row["roles"]:
            yield dict(fields[role], locator=f"line:{line}"), None


def selected_decisions(proof, certificate, *, task, context, receipt, location, reviewer):
    require(set(proof) == {"rows", "expanded"} and isinstance(proof["rows"], list) and proof["rows"]
            and certificate == _certificate(receipt, proof), "different JISC extraction")
    yield from rules.jisc_records(_records(proof), task=task, receipt=receipt, reviewer=reviewer,
                                  location=location, context=context)
