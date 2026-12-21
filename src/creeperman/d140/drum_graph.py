"""Bounded replay of the University of Minnesota DRUM 10.13020/D62684 link graph.

Never extract member paths, infer years from a volume or invent HTTP URLs.
The input digest and length identify exactly the bytes present, including
when the acquisition receipt is for a truncated tar. A partial CSV needs
the matching Hadoop checksum file and a complete newline-delimited row.
"""
from __future__ import annotations

import hashlib
import os
import re
import struct
import tarfile
import zlib
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import date
from functools import lru_cache
from pathlib import Path, PurePosixPath
from typing import NamedTuple
from urllib.parse import parse_qs

from ..core import YEARS, host
from .common import digest, fingerprint, integer, require
from .custodian_rules import _authority, _custodian, _recovery

VERSION = "d140.umn-drum.d62684.link-list.v1"
DOI = "10.13020/D62684"
_FILENAME = r"EARLYWEB_1996_2000_part(0[1-9]|1[0-6])\.tar"
_CSV = re.compile(r"part-[0-9]+(?:-[A-Za-z0-9-]+)?\.csv")
_CHUNK = 1024 * 1024


def _source(url):
    original, custody = _recovery(url)
    p = _authority(original)
    old = re.fullmatch(r"/bitstream/11299/200445/([0-9]+)/" + _FILENAME, p.path)
    modern = re.fullmatch(r"/bitstream/handle/11299/200445/" + _FILENAME, p.path)
    parameters = parse_qs(p.query)
    require(p.hostname == "conservancy.umn.edu" and not p.fragment
            and ((old and int(old[1]) == int(old[2]) and not p.query)
                 or (modern and set(parameters) <= {"sequence", "isAllowed"}
                     and parameters.get("sequence") == [str(int(modern[1]))])),
            "unexpected UMN DRUM dataset or volume")
    return original, custody.strftime("%Y%m%d%H%M%S") if custody else None


@dataclass(frozen=True)
class Member:
    name: str
    ordinal: int
    header_offset: int
    data_offset: int
    declared_bytes: int
    verified_bytes: int
    csv_bytes: int
    csv_sha256: str
    crc: dict | None

    @property
    def partial(self):
        return self.declared_bytes != self.verified_bytes


@dataclass(frozen=True)
class Inventory:
    path: Path
    identity: tuple
    source_url: str
    original_url: str
    custody_time: str | None
    input_sha256: str
    input_bytes: int
    members: tuple[Member, ...]


def _id(f):
    st = os.fstat(f.fileno())
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _chunks(f, offset, count):
    f.seek(offset)
    while count > 0:
        block = f.read(min(_CHUNK, count))
        require(block, "short DRUM input")
        count -= len(block)
        yield block


def _digest(f, offset, count):
    result = hashlib.sha256()
    for chunk in _chunks(f, offset, count):
        result.update(chunk)
    return result.hexdigest()


def _crc(f, sidecar, member, available):
    """Check all available complete blocks, including a true end-of-file tail."""
    f.seek(sidecar.offset_data)
    header = f.read(8)
    require(len(header) == 8 and header[:4] == b"crc\x00", "invalid Hadoop checksum header")
    size = struct.unpack_from(">I", header, 4)[0]
    require(0 < size <= _CHUNK and _CHUNK % size == 0, "unsupported DRUM checksum block size")
    count = (member.size + size - 1) // size
    require(sidecar.size == 8 + 4 * count, "checksum length does not cover declared member")
    length = available if available == member.size else available // size * size
    index = 0
    for block in _chunks(f, member.offset_data, length):
        # _chunks resumes at the data cursor after this temporary sidecar read.
        cursor = f.tell()
        f.seek(sidecar.offset_data + 8 + index * 4)
        expected = f.read(4 * ((len(block) + size - 1) // size))
        f.seek(cursor)
        for pos in range(0, len(block), size):
            require(zlib.crc32(block[pos:pos + size]) == struct.unpack_from(">I", expected, pos // size * 4)[0],
                    "DRUM block checksum mismatch")
            index += 1
    return length, {"name": sidecar.name, "offset": sidecar.offset_data,
                    "sha256": _digest(f, sidecar.offset_data, sidecar.size),
                    "block_bytes": size, "verified_blocks": index, "algorithm": "Hadoop CRC32"}


def _last_newline(f, offset, size):
    while size:
        n = min(size, _CHUNK)
        size -= n
        f.seek(offset + size)
        pos = f.read(n).rfind(b"\n")
        if pos >= 0:
            return size + pos + 1
    return 0


def inspect_members(path, *, source_url, input_sha256, input_bytes):
    """Pin the tar or acquired prefix and inventory exact, readable CSV ranges."""
    original, custody = _source(source_url)
    path = Path(path).resolve()
    with path.open("rb") as f:
        identity = _id(f)
        require(identity[2] == input_bytes and _digest(f, 0, input_bytes) == input_sha256,
                "UMN DRUM input identity mismatch")
        items, members, ordinals = {}, [], {}
        f.seek(0)
        with tarfile.open(fileobj=f, mode="r:") as archive:
            ordinal = 0
            while True:
                obj = archive.next()
                if obj is None:
                    break
                ordinal += 1
                if obj.isfile():
                    name = PurePosixPath(obj.name)
                    require(not name.is_absolute() and ".." not in name.parts and name not in items
                            and obj.sparse is None and obj.size >= 0,
                            "ambiguous DRUM member")
                    items[name] = obj
                    ordinals[name] = ordinal
                if archive.offset + 512 > input_bytes:
                    break
        for name, obj in items.items():
            if not _CSV.fullmatch(name.name):
                continue
            available = min(input_bytes - obj.offset_data, obj.size)
            sidecar = items.get(name.with_name("." + name.name + ".crc"))
            if sidecar and sidecar.offset_data + sidecar.size <= input_bytes:
                verified, crc = _crc(f, sidecar, obj, available)
            elif available < obj.size:
                continue   # no independent proof for a cut member
            else:
                verified, crc = available, None
            size = verified if verified == obj.size else _last_newline(f, obj.offset_data, verified)
            if size:
                members.append(Member(str(name), ordinals[name], obj.offset, obj.offset_data, obj.size, verified, size,
                                      _digest(f, obj.offset_data, size), crc))
        require(_id(f) == identity and members, "no stable DRUM CSV members")
        return Inventory(path, identity, source_url, original, custody, input_sha256, input_bytes, tuple(members))


@lru_cache(maxsize=262144)
def _literal(raw):
    try:
        return host(raw.decode("ascii"))
    except ValueError:
        return None


@lru_cache(maxsize=8192)
def _stamp(raw):
    try:
        if len(raw) == 8 and raw.isdigit():
            return date(int(raw[:4]), int(raw[4:6]), int(raw[6:]))
    except ValueError:
        pass
    return None


class Edge(NamedTuple):
    line: int
    offset: int
    raw: bytes
    stamp: date
    source: str | None
    target: str | None


def _parse_edge(line, offset, raw, counts):
    counts["rows"] += 1
    fields = raw.removesuffix(b"\n").removesuffix(b"\r").split(b",")
    if (len(fields) != 5 or not fields[3].isdigit() or not fields[4].isdigit()
            or not fields[3].strip(b"0") or b'"' in raw or b"\n" in raw[:-1] or b"\r" in raw[:-2]):
        counts["invalid_schema"] += 1
        return None
    stamp = _stamp(fields[2])
    if stamp is None:
        counts["invalid_calendar"] += 1
        return None
    if stamp.year not in YEARS:
        counts["outside_target_years"] += 1
        return None
    u, v = _literal(fields[0]), _literal(fields[1])
    if u is None:
        counts["invalid_source"] += 1
    if v is None:
        counts["invalid_target"] += 1
    counts["dated_rows"] += 1
    return Edge(line, offset, raw, stamp, u, v)


def iter_edges(inventory: Inventory, member: Member, *, stats=None):
    """Stream core-year rows. A bad endpoint does not poison its valid peer."""
    require(member in inventory.members, "member outside verified DRUM inventory")
    counts = stats if stats is not None else Counter()
    with inventory.path.open("rb") as f:
        require(_id(f) == inventory.identity, "DRUM archive changed")
        f.seek(member.data_offset)
        line, offset = 0, 0
        while offset < member.csv_bytes:
            raw = f.readline(min(65536, member.csv_bytes - offset))
            require(raw and (raw.endswith(b"\n") or offset + len(raw) == member.csv_bytes),
                    "truncated or oversized DRUM record")
            start = offset
            offset += len(raw)
            line += 1
            if edge := _parse_edge(line, start, raw, counts):
                yield edge
        require(_id(f) == inventory.identity, "DRUM archive changed during review")


def _observation(inventory, member, edge, role, hostname):
    """Rows are re-read by the authority, never reconstructed from a bare key."""
    locator = f"tar:{member.name}#L{edge.line}:bytes={edge.offset}+{len(edge.raw)}:{role}"
    witness = {"doi": DOI, "original_url": inventory.original_url, "recovery_url": inventory.source_url,
               "custody_time": inventory.custody_time, "member": asdict(member),
               "member_partial": member.partial, "archive_bytes": inventory.input_bytes,
               "archive_sha256": inventory.input_sha256, "archive_offset": member.data_offset + edge.offset,
               "line": edge.line, "csv_offset": edge.offset,
               "row_sha256": hashlib.sha256(edge.raw).hexdigest(), "row_hex": edge.raw.hex(),
               "date_basis": "UMN DRUM per-edge YYYYMMDD capture in CSV column 3",
               "capture_yyyymmdd": edge.raw.split(b",")[2].decode("ascii"),
               "graph_role": role, "source_hostname": edge.source, "target_hostname": edge.target,
               "entry_location": locator, "listing": "UMN DRUM dated web link graph",
               "extraction": "creeperman.d140.drum_graph.iter_edges", "version": VERSION}
    return {"version": VERSION, "hostname": hostname, "year": edge.stamp.year,
            "date": edge.stamp.isoformat(), "source_url": inventory.source_url,
            "source_sha256": inventory.input_sha256, "locator_line": edge.line,
            "record_locator": locator, "witness": witness}


def _decision(inventory, member, edge, role, *, task, context, receipt, location, reviewer):
    hostname = edge.source if role == "source" else edge.target
    if hostname:
        return _custodian(task, _observation(inventory, member, edge, role, hostname),
                          context, receipt, location, reviewer, graph=True,
                          semantics="umn_drum_link_list_row_capture_date",
                          reason="UMN DRUM 10.13020/D62684 item-level dated link graph endpoint")


def drum_decisions(path, *, task, context, receipt, location, reviewer, wanted=None, stats=None):
    """Yield the first eligible proof per key, optionally only for B/A misses.

    wanted is an optional (hostname, year) set computed by the caller. It is
    solely a filter. Every result still requires a matching row in the archive.
    """
    inventory = inspect_members(path, source_url=task["source_url"],
                                input_sha256=task["input"]["sha256"], input_bytes=task["input"]["bytes"])
    seen = set()
    for member in inventory.members:
        for edge in iter_edges(inventory, member, stats=stats):
            for role, hostname in (("source", edge.source), ("target", edge.target)):
                key = (hostname, edge.stamp.year)
                if not hostname or (wanted is not None and key not in wanted) or key in seen:
                    continue
                seen.add(key)
                result = _decision(inventory, member, edge, role, task=task, context=context,
                                   receipt=receipt, location=location, reviewer=reviewer)
                if result:
                    yield result


def selected_rows(path, *, source_url, input_sha256, input_bytes, wanted):
    """Issue a narrow local extraction after validating the retained volume.

    The certificate belongs to the trusted operator who checked the volume.
    A copied row and a claimant-supplied hash alone cannot prove membership.
    """
    inv = inspect_members(path, source_url=source_url, input_sha256=input_sha256, input_bytes=input_bytes)
    missing = set(wanted)
    require(missing and all(host(h) == h and type(y) is int and y in YEARS for h, y in missing),
            "an exact DRUM selection is required")
    members, rows = {}, []
    for m in inv.members:
        for edge in iter_edges(inv, m):
            roles = []
            for role, hostname in (("source", edge.source), ("target", edge.target)):
                key = hostname, edge.stamp.year
                if key in missing:
                    missing.remove(key)
                    roles.append(role)
            if roles:
                members[str(m.ordinal)] = asdict(m)
                rows.append(dict(member=m.ordinal, line=edge.line, offset=edge.offset, roles=roles,
                                 raw=edge.raw.hex(), sha256=hashlib.sha256(edge.raw).hexdigest()))
            if not missing:
                break
        if not missing:
            break
    require(not missing and _path_identity(inv.path) == inv.identity, "missing DRUM selection or changed volume")
    proof = dict(members=members, rows=rows)
    certificate = dict(schema="d140.drum-extraction.v1", extractor=VERSION, url=source_url,
                       input_sha256=input_sha256, input_bytes=input_bytes, proof_sha256=fingerprint(proof),
                       member_sha256={key: value["csv_sha256"] for key, value in members.items()})
    return proof, certificate


def _path_identity(path):
    with path.open("rb") as file:
        return _id(file)


def selected_decisions(proof, certificate, *, task, context, receipt, location, reviewer):
    """Re-evaluate only operator-certified, byte-located original graph rows."""
    original, custody = _source(task["source_url"])
    total = integer(task["input"]["bytes"], 1)
    require(set(proof) == {"members", "rows"} and proof["members"] and proof["rows"]
            and certificate == dict(schema="d140.drum-extraction.v1", extractor=VERSION,
                                    url=task["source_url"], input_sha256=task["input"]["sha256"],
                                    input_bytes=total, proof_sha256=fingerprint(proof),
                                    member_sha256={k: v["csv_sha256"] for k, v in proof["members"].items()}),
            "different DRUM extraction")
    members = {}
    for key, spec in proof["members"].items():
        m = Member(**spec)
        name = PurePosixPath(m.name)
        require(key == str(integer(m.ordinal, 1)) and not name.is_absolute()
                and ".." not in name.parts and _CSV.fullmatch(name.name) and digest(m.csv_sha256)
                and integer(m.header_offset) % 512 == 0 and integer(m.data_offset, m.header_offset + 512) % 512 == 0
                and integer(m.csv_bytes, 1) <= integer(m.verified_bytes, 1) <= integer(m.declared_bytes, 1)
                and m.data_offset + m.verified_bytes <= total, "invalid DRUM member location")
        if m.partial:
            require(m.crc and m.data_offset + m.declared_bytes > total, "unverified incomplete DRUM member")
        else:
            require(m.csv_bytes == m.declared_bytes, "incomplete verified CSV")
        if m.crc:
            block = integer(m.crc["block_bytes"], 1, _CHUNK)
            require(m.crc["algorithm"] == "Hadoop CRC32" and digest(m.crc["sha256"])
                    and m.crc["name"] == str(name.with_name("." + name.name + ".crc"))
                    and integer(m.crc["offset"]) + 8 + 4 * ((m.declared_bytes + block - 1) // block) <= total
                    and integer(m.crc["verified_blocks"], 1) == (m.verified_bytes + block - 1) // block
                    and (not m.partial or m.verified_bytes % block == 0), "invalid DRUM block witness")
        members[m.ordinal] = m
    inv = Inventory(Path("."), (), task["source_url"], original, custody, task["input"]["sha256"],
                    total, tuple(members.values()))
    used, seen = set(), set()
    for r in proof["rows"]:
        m = members[integer(r["member"], 1)]
        used.add(m.ordinal)
        raw = bytes.fromhex(r["raw"])
        offset, line = integer(r["offset"]), integer(r["line"], 1)
        require(0 < len(raw) <= 65536 and raw.hex() == r["raw"] and offset + len(raw) <= m.csv_bytes
                and (raw.endswith(b"\n") or not m.partial and offset + len(raw) == m.csv_bytes)
                and (line == 1) == (offset == 0) and line <= offset + 1
                and hashlib.sha256(raw).hexdigest() == r["sha256"]
                and r["roles"] in (["source"], ["target"], ["source", "target"]), "invalid DRUM row locator")
        edge = _parse_edge(line, offset, raw, Counter())
        require(edge is not None, "invalid DRUM row")
        for role in r["roles"]:
            result = _decision(inv, m, edge, role, task=task, context=context,
                               receipt=receipt, location=location, reviewer=reviewer)
            require(result and (result["hostname"], result["year"]) not in seen, "ineligible or duplicate DRUM key")
            seen.add((result["hostname"], result["year"]))
            yield result
    require(used == set(members), "unreferenced DRUM member")
