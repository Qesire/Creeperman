from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import json
import os
from pathlib import Path
import runpy
import struct

import pytest

pytest.importorskip("duckdb")

from creeperman import local_pack, replica_transfer as channel
from creeperman.core import audit_binding, canonical, sha
from creeperman.sources import parse_cdxj_line

make = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/make_fixture.py"))["make"]


@pytest.fixture
def site(tmp_path):
    baseline, audit, model, _ = make(tmp_path / "authority")
    authority = audit_binding(audit, model)[0]["id"]
    ledger = tmp_path / "reviewed.jsonl"
    pointer = tmp_path / "current.json"
    config = {"state": str(tmp_path / "hub"), "baseline": str(baseline), "model": str(model),
              "audit": str(audit), "reviewed_pointer": str(pointer)}
    def update(hosts):
        ledger.write_bytes(b"".join(canonical(dict(hostname=h, year=y, authority=authority,
                                                 validation_status="verified_web_year")) for y, h in hosts))
        pointer.write_bytes(canonical({"ledger":str(ledger), "sha256":sha(ledger), "authority":authority}))
    update([])
    return (baseline, audit, model, tmp_path / "disk-fences"), config, update


def put(tmp, raw, disk, family="fixture", out="batch.gz"):
    part = tmp / "shard.cdxj"
    part.write_bytes(raw)
    return channel.pack(part, *disk, "edition-1", family, tmp / out)


def cdx(year, host, path="/", end=b"\n"):
    return f'- {year}0101000000 {{"url":"http://{host}{path}","digest":"AAA","offset":"002"}}'.encode() + end


def rows(path):
    return [json.loads(row) for row in Path(path).read_bytes().splitlines()]


def test_replica_exact_host_year_raw_witness_and_ledger_retraction(tmp_path, site):
    disk, config, update = site
    originals = [cdx(1996, "example.com"), b"\r\n", cdx(1997, "example.com", end=b"\r"),
                 cdx(1997, "example.com", "/two", b"\r\n"), b"bad\xff\n",
                 cdx(2008, "outside.org"), cdx(1997, "www.example.com", end=b"")]
    update([(1997, "example.com")])
    packet = tmp_path / "batch.gz"
    report = put(tmp_path, b"".join(originals), disk)
    assert report["counts"] == {"source_lines":7,"blank_lines":1,"baseline_rows":1,"residual_rows":3,"rejected_rows":2}
    assert packet.read_bytes()[9] == 255
    assert report == put(tmp_path, b"".join(originals), disk)
    first = channel.accept(packet, config, tmp_path / "out", expect_sha256=sha(packet))
    assert [(r["record_line"], r["hostname"]) for r in rows(first["pending_path"])] == [(7,"www.example.com")]
    assert channel.accept(packet, config, tmp_path / "out") == first
    assert first["reviewed_rows"] == 2 and first["qualified_new_eed"] is None
    quarantined = rows(Path(first["receipt_path"]).with_name("quarantine.jsonl"))
    assert [(r["first_line"], r["last_line"], r["reason"]) for r in quarantined] == [
        (5,5,"malformed_cdxj"), (6,6,"outside_core_years")]
    # Hub has only the packet. The corresponding complete shard remains at its original disk.
    assert not (Path(config["state"]) / "store" / "objects" / report["source_ref"]["sha256"]).exists()
    packet.unlink()
    (tmp_path / "shard.cdxj").unlink()
    update([])
    new = channel.accept(Path(first["packet_path"]), config, tmp_path / "out")
    assert new["reviewed_sha256"] != first["reviewed_sha256"] and new["pending_keys"] == 2
    for r, n in zip(rows(new["pending_path"]), (3, 4, 7), strict=True):
        assert r["record_line"] == n and r["validation_status"] == "pending_review"
        assert r["raw_record_sha256"] == hashlib.sha256(originals[n-1]).hexdigest()
        assert all(r[k] == v for k, v in parse_cdxj_line(originals[n-1].decode().strip(), n).items())
        assert r["source_ref"] == report["source_ref"] and r["replica_packet_ref"] == new["packet_ref"]
    assert len(rows(first["pending_path"])) == 1


def test_zero_packets_independent_replica_caches_and_atomic_directory_replay(tmp_path, site):
    disk, config, _ = site
    folder = tmp_path / "shards"
    folder.mkdir()
    for path, raw in [("a", cdx(1996, "example.com")), ("b", cdx(1996, "example.com")), ("c", b"")]:
        (folder / (path + ".cdxj")).write_bytes(raw)
    def execute(cache):
        return channel.pack_directory(folder, *disk[:3], cache, "edition-1", "fixture", tmp_path / "outbox")
    with ThreadPoolExecutor(2) as pool:
        reports = list(pool.map(execute, [disk[3], tmp_path / "another-disk-index"]))
    assert all(r["shards"] == 3 and r["unique_packets"] == 2 and r["index_metrics"]["years_built"] == 6 for r in reports)
    assert execute(disk[3])["index_metrics"]["years_reused"] == 6
    paths = list((tmp_path / "outbox").glob("*.cdxr.gz"))
    assert len(paths) == 2
    def admit(path):
        return channel.accept(path, config, tmp_path / "inbox", expect_sha256=path.name.split(".")[0])
    with ThreadPoolExecutor(2) as pool:
        a, b = pool.map(admit, [paths[0], paths[0]])
    assert a == b and a["pending_rows"] == 0 and Path(a["pending_path"]).read_bytes() == b""


def test_missing_store_root_alias_cannot_change_first_ack_or_replay(tmp_path, site, monkeypatch):
    disk, config, _ = site
    put(tmp_path, cdx(1997, "available.org"), disk)
    root = Path(config["state"]) / "store"
    resolve = Path.resolve
    observations = []
    stores = []

    class ObservedStore(channel.Store):
        def __init__(self, root):
            super().__init__(root)
            stores.append(self)

    class PrefixAlias:
        """Same I/O target, different serialized spelling as on Windows."""
        def __init__(self, path):
            self.path = path

        def __fspath__(self):
            return os.fspath(self.path)

        def __str__(self):
            return "\\\\?\\" + str(self.path)

        def __truediv__(self, name):
            return PrefixAlias(self.path / name)

        def __getattr__(self, name):
            return getattr(self.path, name)

    def resolve_while_root_is_being_created(path, strict=False):
        # Windows realpath's prefix removal probes the filesystem again. Its
        # first resolution of a missing directory can keep a prefix that a
        # later resolution removes. Simulate that exact identity difference
        # without requiring Windows or a probabilistic thread interleaving.
        missing = not path.is_dir() if path == root else False
        resolved = resolve(path, strict=strict)
        if path == root:
            observations.append((missing, strict))
            return PrefixAlias(resolved) if missing else resolved
        return resolved

    monkeypatch.setattr(Path, "resolve", resolve_while_root_is_being_created)
    monkeypatch.setattr(channel, "Store", ObservedStore)
    first = channel.accept(tmp_path / "batch.gz", config, tmp_path / "out")
    receipt = Path(first["receipt_path"])
    original = receipt.read_bytes()
    checksum = receipt.with_name("receipt.sha256").read_bytes()
    replay = channel.accept(tmp_path / "batch.gz", config, tmp_path / "out")
    assert replay == first
    assert observations == [(False, True), (False, True)]
    assert sha(Path(first["packet_path"])) == first["packet_ref"]["sha256"]
    with stores[0].pack_writes():
        writer = local_pack.writer(stores[0].path)
        assert writer is not None and local_pack.writer(stores[1].path) is writer
    assert receipt.read_bytes() == original
    assert receipt.with_name("receipt.sha256").read_bytes() == checksum


def test_frozen_replica_refuses_mutated_source_or_mismatched_fence(tmp_path, site, monkeypatch):
    disk, config, _ = site
    original = channel.BaselineIndex.contains
    def replace_shard(index, *key):
        path = tmp_path / "shard.cdxj"
        mirror = tmp_path / "new"
        mirror.write_bytes(b"changed")
        mirror.replace(path)
        return original(index, *key)
    monkeypatch.setattr(channel.BaselineIndex, "contains", replace_shard)
    with pytest.raises(ValueError, match="shard changed"):
        put(tmp_path, cdx(1997, "different.org"), disk)
    assert not (tmp_path / "batch.gz").exists()
    monkeypatch.setattr(channel.BaselineIndex, "contains", original)
    (disk[0] / "1997.txt").write_bytes(b"different.org\n")
    with pytest.raises(ValueError, match="fingerprint"):
        put(tmp_path, cdx(1997, "different.org"), disk)
    assert not (tmp_path / "batch.gz").exists()
    with pytest.raises(ValueError, match="excluded"):
        put(tmp_path, b"", disk, family="COMMON-CRAWL")


def test_corrupt_packet_authority_reverified_before_publish(tmp_path, site):
    disk, config, _ = site
    raw = cdx(1997, "absent.org")
    put(tmp_path, raw, disk)
    packet = tmp_path / "batch.gz"
    original = packet.read_bytes()
    with pytest.raises(ValueError, match="fingerprint"):
        channel.accept(packet, config, tmp_path / "out", expect_sha256="f" * 64)
    packet.write_bytes(original + original)
    with pytest.raises(ValueError, match="invalid residual"):
        channel.accept(packet, config, tmp_path / "out")
    data = gzip.decompress(original)
    length = struct.unpack_from(">I", data, len(channel.MAGIC))[0]
    prefix = len(channel.MAGIC) + 4
    header = json.loads(data[prefix:prefix+length])
    suffix = data[prefix+length:]
    for field, new in [("authority", "f"*64), ("source_ref", {"sha256":"f"*64,"bytes":len(raw)})]:
        altered = canonical({**header, field:new})
        packet.write_bytes(gzip.compress(channel.MAGIC + struct.pack(">I", len(altered)) + altered + suffix))
        with pytest.raises(ValueError, match="authority|source reference"):
            channel.accept(packet, config, tmp_path / "out")
    # A well-formed record labelled residual still undergoes central B membership checks.
    changed = cdx(1997, "same.org")
    altered = canonical({**header, "source_ref": {"sha256":hashlib.sha256(changed).hexdigest(),"bytes":len(changed)}})
    packet.write_bytes(gzip.compress(channel.MAGIC + struct.pack(">I", len(altered)) + altered +
                                     bytes([channel.RESIDUAL]) + struct.pack(">I", len(changed)) + changed))
    with pytest.raises(ValueError, match="residual"):
        channel.accept(packet, config, tmp_path / "out")
    assert not list((tmp_path / "out").rglob("receipt.json"))


def test_accept_directory_serves_siblings_and_reopens_reviewed_keys(tmp_path, site, capsys):
    disk, config, update = site
    inputs = tmp_path / "inputs"
    inbox = tmp_path / "inbox"
    views = tmp_path / "views"
    inputs.mkdir()
    (inputs / "a.cdxj").write_bytes(cdx(1997, "available.org"))
    (inputs / "b.cdxj").write_bytes(cdx(1997, "under-review.org"))
    channel.pack_directory(inputs, *disk, "edition-1", "fixture", inbox)
    update([(1997, "under-review.org")])
    cfg = tmp_path / "config.json"
    cfg.write_bytes(canonical(config))
    argv = ["accept-directory", "--config", str(cfg), "--out", str(views), "--directory", str(inbox)]
    broken = inbox / ("f" * 64 + ".cdxr.gz")
    broken.write_bytes(b"bad")
    (inbox / ("3" * 64 + ".cdxr.gz.partial")).write_bytes(b"in progress")
    (inbox / "notes").write_bytes(b"unrelated")
    assert channel.main(argv) == 1
    first = json.loads(capsys.readouterr().out)
    assert (first["processed"], first["accepted"], first["failed"]) == (3, 2, 1)
    assert first["errors"][0]["packet"] == broken.name
    assert sum(len(rows(x)) for x in views.rglob("pending.jsonl")) == 1
    broken.unlink()
    assert channel.main(argv) == 0
    assert json.loads(capsys.readouterr().out)["reused"] == 2
    update([])
    assert channel.main(argv) == 0
    assert json.loads(capsys.readouterr().out)["accepted"] == 2
    assert sum(len(rows(x)) for x in views.rglob("pending.jsonl")) == 3
    current_sha = json.loads(Path(config["reviewed_pointer"]).read_bytes())["sha256"]
    saved = next(views.glob(f"*/{current_sha}/pending.jsonl"))
    saved.write_bytes(b"corrupt")
    assert channel.main(argv) == 1
    damaged = json.loads(capsys.readouterr().out)
    assert (damaged["reused"], damaged["accepted"], damaged["failed"]) == (1, 0, 1)
    assert "saved review view" in damaged["errors"][0]["error"]


def test_single_empty_shard_still_requires_a_complete_frozen_replica(tmp_path, site):
    disk, _, _ = site
    (disk[0] / "2001.txt").unlink()
    with pytest.raises(FileNotFoundError):
        put(tmp_path, b"", disk)
    assert not (tmp_path / "batch.gz").exists()


def test_repeated_cdxj_rows_are_one_pending_exact_host_year(tmp_path, site):
    disk, config, update = site
    host = "world-trade-center-news-pentagon.com"
    raw = b"".join(cdx(2001, host, f"/capture-{i}") for i in range(66))
    packed = put(tmp_path, raw, disk)
    assert packed["counts"]["residual_rows"] == 66
    assert packed["host_year_counts"]["residual_host_years"] == 1
    assert packed["host_year_counts"]["duplicate_residual_rows"] == 65
    accepted = channel.accept(tmp_path / "batch.gz", config, tmp_path / "out")
    assert accepted["pending_rows"] == 66
    assert accepted["pending_host_years"] == accepted["pending_keys"] == 1
    assert accepted["duplicate_pending_rows"] == 65
    assert accepted["qualified_new_host_years"] is None and accepted["qualified_new_eed"] is None
    assert len(rows(accepted["pending_path"])) == 66
    # Qualification is a separate ledger operation. Its update removes this
    # one key, while the 66 original witnesses stay available for inspection.
    update([(2001, host)])
    reviewed = channel.accept(tmp_path / "batch.gz", config, tmp_path / "out")
    assert reviewed["pending_rows"] == reviewed["pending_host_years"] == 0
    assert reviewed["already_reviewed_host_years"] == 1 and reviewed["reviewed_rows"] == 66
