import hashlib
import io
import json
import multiprocessing
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import runpy
import sqlite3
import sys
from types import SimpleNamespace

import pytest

from creeperman.store import Store


def _ref(body):
    return {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}


def _loose(store, ref):
    return store.path / "objects" / ref["sha256"]


def _run_pair(target, argument_sets):
    ctx = multiprocessing.get_context("spawn")
    start = ctx.Barrier(2)
    results = ctx.Queue()
    workers = [ctx.Process(target=target, args=(*arguments, start, results)) for arguments in argument_sets]
    for worker in workers:
        worker.start()
    try:
        for worker in workers:
            worker.join(timeout=60)
            assert worker.exitcode == 0
        return [results.get(timeout=5) for _ in workers]
    finally:
        for worker in workers:
            if worker.is_alive():
                worker.terminate()
                worker.join()
        results.close()
        results.join_thread()


def _write_in_subprocess(root, writer, start, results):
    store = Store(root)
    start.wait(timeout=20)
    with store.pack_writes():
        shared = store.put_bytes(b"same object")
        distinct = store.put_bytes(writer.encode())
    results.put((shared, distinct))


def _abrupt_write(root):
    from creeperman.local_pack import session

    store = Store(root)
    with session(store.path, create=True) as db:
        db.execute("PRAGMA cache_size=8")
        with store.pack_writes():
            store.put_bytes(b"interrupted transaction")
            # Force dirty pages to disk and leave a hot rollback journal.
            for i in range(32):
                store.put_bytes(bytes([i]) * 65536)
            os._exit(23)


def test_packed_store_preserves_refs_verification_and_legacy_paths(tmp_path):
    store = Store(str(tmp_path / "packed"))
    loose = Store(str(tmp_path / "ordinary"))
    body = b"z" * (64 * 1024)
    source = tmp_path / "source.cdxj"
    source.write_bytes(body)
    data = {"input": _ref(body), "source": "fixture"}
    legacy = store.put_bytes(b"legacy loose object")
    assert _loose(store, legacy).is_file()
    with store.pack_writes():
        ref = store.put(source, snapshot=True)
        manifest = store.put_json(data)
        empty = store.put_bytes(b"")
        large = store.put_bytes(body + b"z")
    assert ref == loose.put(source)
    assert manifest == loose.put_json(data)
    assert empty == loose.put_bytes(b"")
    assert large == loose.put_bytes(body + b"z")
    assert _loose(store, large).read_bytes() == body + b"z"
    assert all(not _loose(store, obj).exists() for obj in [ref, manifest, empty])

    reopened = Store(str(store.path))
    assert reopened.get_local_bytes(legacy, limit=100) == b"legacy loose object"
    assert reopened.get_json(manifest) == data
    assert reopened.get_local_bytes(empty, limit=0) == b""
    dest = io.BytesIO()
    aggregate = hashlib.sha256()
    reopened.copy_verified(ref, dest, aggregate=aggregate)
    assert dest.getvalue() == body and aggregate.hexdigest() == ref["sha256"]
    with pytest.raises(ValueError):
        reopened.get_local_bytes(ref, limit=len(body) - 1)
    with pytest.raises(ValueError):
        reopened.copy_verified({**ref, "bytes": ref["bytes"] - 1}, io.BytesIO())

    exported = reopened.materialize(ref, tmp_path / "exported.cdxj")
    assert exported.read_bytes() == body
    with pytest.raises(FileExistsError):
        reopened.materialize(ref, exported)
    assert not _loose(store, ref).exists()
    path = reopened.path / reopened.key(ref)
    assert path == _loose(reopened, ref) and path.read_bytes() == body
    exported.write_bytes(b"changed export")
    source.unlink()
    assert path.read_bytes() == body


@pytest.mark.parametrize("invalid", [b"x", "x"])
def test_packed_digest_mismatch_rejects_reads_hydration_and_duplicate_publication(tmp_path, invalid):
    store = Store(str(tmp_path))
    body = b"original object"
    with store.pack_writes():
        ref = store.put_bytes(body)
    with closing(sqlite3.connect(tmp_path / "small-objects.sqlite")) as db, db:
        db.execute("PRAGMA ignore_check_constraints=ON")
        assert db.execute("UPDATE objects SET body=? WHERE sha=?", (invalid * len(body), ref["sha256"])).rowcount == 1
    with pytest.raises(ValueError):
        store.copy_verified(ref, io.BytesIO())
    with pytest.raises(ValueError):
        store.get_local_bytes(ref, limit=100)
    with pytest.raises(ValueError):
        store.key(ref)
    assert not _loose(store, ref).exists()
    with pytest.raises(ValueError):
        store.materialize(ref, tmp_path / "rejected")
    assert not (tmp_path / "rejected").exists()
    with pytest.raises(ValueError):
        with store.pack_writes():
            store.put_bytes(body)


    with pytest.raises(ValueError):
        store.put_bytes(body)

    # A correct materialized duplicate must not mask corruption in the packed row.
    _loose(store, ref).write_bytes(body)
    with pytest.raises(ValueError):
        with store.pack_writes():
            store.put_bytes(body)


def test_existing_reader_detects_pack_created_by_concurrent_writer(tmp_path):
    from creeperman.local_pack import session

    store = Store(str(tmp_path))
    legacy = store.put_bytes(b"legacy")

    def publish():
        with store.pack_writes():
            return store.put_bytes(b"newly packed")

    with session(store.path), ThreadPoolExecutor(max_workers=1) as other_thread:
        assert store.get_local_bytes(legacy, limit=100) == b"legacy"
        ref = other_thread.submit(publish).result(timeout=10)
        assert store.get_local_bytes(ref, limit=100) == b"newly packed"


def test_loose_read_during_first_pack_schema_initialization(tmp_path):
    store = Store(str(tmp_path))
    legacy = store.put_bytes(b"existing loose bytes")
    with closing(sqlite3.connect(store.path / "small-objects.sqlite")) as initializing:
        initializing.execute("BEGIN IMMEDIATE")
        initializing.execute("CREATE TABLE objects(sha TEXT PRIMARY KEY, body BLOB)")
        assert store.get_local_bytes(legacy, limit=100) == b"existing loose bytes"
        initializing.rollback()


def test_pack_transaction_rollback_and_abrupt_exit(tmp_path):
    store = Store(str(tmp_path / "store"))
    with store.pack_writes():
        committed = store.put_bytes(b"committed transaction")
    with pytest.raises(RuntimeError, match="cancel"):
        with store.pack_writes():
            abandoned = store.put_bytes(b"abandoned transaction")
            raise RuntimeError("cancel")
    ctx = multiprocessing.get_context("spawn")
    child = ctx.Process(target=_abrupt_write, args=(str(store.path),))
    child.start()
    child.join(timeout=30)
    if child.is_alive():
        child.terminate()
        child.join()
    assert child.exitcode == 23
    journal = store.path / "small-objects.sqlite-journal"
    assert journal.stat().st_size > 512
    with journal.open("rb") as source:
        assert any(source.read(8))
    reopened = Store(str(store.path))
    assert reopened.get_local_bytes(committed, limit=100) == b"committed transaction"
    for missing in [abandoned, _ref(b"interrupted transaction")]:
        with pytest.raises(FileNotFoundError):
            reopened.get_local_bytes(missing, limit=100)


def test_two_pack_writers_share_object_without_losing_distinct_writes(tmp_path):
    root = tmp_path / "store"
    reports = _run_pair(_write_in_subprocess, [(str(root), writer) for writer in ("one", "two")])
    reopened = Store(str(root))
    assert {report[0]["sha256"] for report in reports} == {_ref(b"same object")["sha256"]}
    assert {reopened.get_local_bytes(report[1], limit=100) for report in reports} == {b"one", b"two"}


@pytest.fixture
def directory_inputs(tmp_path):
    pytest.importorskip("duckdb")
    from creeperman.core import audit_binding, canonical, sha

    make = runpy.run_path(str(Path(__file__).resolve().parents[1] / "examples/make_fixture.py"))["make"]
    baseline, audit, model, _ = make(tmp_path / "authority")
    ledger = tmp_path / "ledger.jsonl"
    ledger.touch()
    pointer = tmp_path / "current.json"
    pointer.write_bytes(canonical({"ledger": ledger.name, "sha256": sha(ledger),
                                   "authority": audit_binding(audit, model)[0]["id"]}))
    directory = tmp_path / "cdxj"
    directory.mkdir()
    for i in range(70):
        (directory / f"{i:02}.cdxj").write_bytes(
            f'- 19990101000000 {{"url":"http://s{i}.com/"}}\n'.encode())

    return directory, {"baseline": str(baseline), "model": str(model), "audit": str(audit),
                       "reviewed_pointer": str(pointer), "edge_workers": 1}


def test_directory_fresh_resume_and_manual_export_match_loose_store(
        tmp_path, directory_inputs, monkeypatch, capsys):
    from creeperman import local_node
    from creeperman.core import canonical

    directory, settings = directory_inputs
    def cli(config, *args):
        monkeypatch.setattr(sys, "argv", ["creeperman-local-node", "--config", str(config), *map(str, args)])
        local_node.main()
        return json.loads(capsys.readouterr().out)

    for mode in ("loose", "packed"):
        state = tmp_path / mode
        config = tmp_path / f"{mode}.json"
        config.write_bytes(canonical({"state": str(state), **settings}))
        out = tmp_path / f"{mode}-out"
        flags = [] if mode == "packed" else ["--no-pack-small-objects"]
        run = ["run-directory", "--directory", directory, "--out", out, "--source-id", "fixture",
               "--origin-family", "synthetic_fixture"]
        first = cli(config, *run, *flags)
        assert (first["batches"], first["reused_batches"], first["original_rows"]) == (1, 0, 70)
        receipt = json.loads((out / "batch-000001.receipt.json").read_bytes())
        if mode == "packed":
            store = Store(str(state / "store"))
            job = json.loads((out / "manifest.json").read_bytes())["body"]["inputs"][0]["job_ref"]
            raw = store.get_json(job)["input"]
            index = store.get_json(receipt["receipt"]["delivery"])["indexes"][0]["index"]
            assert all(not _loose(store, ref).exists() for ref in (job, raw, index))
            original_receipt = (out / "batch-000001.receipt.json").read_bytes()
            original_index = store.get_local_bytes(index, limit=65536)
            with closing(sqlite3.connect(store.path / "small-objects.sqlite")) as db, db:
                assert db.execute("DELETE FROM objects WHERE sha=?", (index["sha256"],)).rowcount == 1
            assert cli(config, *run)["reused_batches"] == 1
            assert store.get_local_bytes(index, limit=65536) == original_index
            assert (out / "batch-000001.receipt.json").read_bytes() == original_receipt
        assert cli(config, *run)["reused_batches"] == 1
        manual = tmp_path / f"{mode}-export.jsonl"
        assert cli(config, "export", "--workflow-id", receipt["workflow_id"], "--out", manual)["rows"] == 70
        assert manual.read_bytes() == (out / "batch-000001.jsonl").read_bytes()
    for name in ("batch-000001.receipt.json", "batch-000001.jsonl"):
        assert (tmp_path / "packed-out" / name).read_bytes() == (tmp_path / "loose-out" / name).read_bytes()


def _run_directory_in_subprocess(settings, directory, out, start, results):
    from creeperman.local_node import run_directory

    start.wait(timeout=30)
    args = SimpleNamespace(directory=directory, out=out, source_id="fixture", origin_family="synthetic_fixture",
                           pack_small_objects=True)
    summary = run_directory(settings, args)
    workflow_ids = json.loads((out / "complete.json").read_bytes())["workflow_ids"]
    results.put((summary["original_rows"], workflow_ids))


def test_separate_directory_processes_share_one_packed_node(tmp_path, directory_inputs):
    directory, settings = directory_inputs
    settings = {"state": str(tmp_path / "node"), **settings}
    outputs = [tmp_path / "out-a", tmp_path / "out-b"]
    reports = _run_pair(_run_directory_in_subprocess, [(settings, directory, out) for out in outputs])
    assert reports[0] == reports[1] and reports[0][0] == 70
    assert (outputs[0] / "batch-000001.receipt.json").read_bytes() == (
        outputs[1] / "batch-000001.receipt.json").read_bytes()


@pytest.mark.parametrize("existing_when", ["before", "during", "crowded"])
def test_bulk_pack_checks_old_and_concurrent_loose_objects(tmp_path, existing_when):
    store = Store(str(tmp_path))
    original = b"immutable evidence"
    ref = _ref(original)
    path = _loose(store, ref)
    if existing_when == "crowded":
        for i in range(1025):
            (path.parent / str(i)).touch()
    if existing_when != "during":
        path.write_bytes(b"!" * len(original))
    with pytest.raises(ValueError, match="existing local object corrupted"):
        with store.pack_writes(bulk=True):
            store.put_bytes(original)
            if existing_when == "during":
                path.write_bytes(b"!" * len(original))
    path.unlink()
    with pytest.raises(FileNotFoundError):
        store.get_local_bytes(ref, limit=100)
