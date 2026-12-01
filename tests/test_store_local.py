import hashlib
import os
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from creeperman.core import canonical
from creeperman.store import Store


def test_local_manifest_reuse_needs_no_staging(tmp_path, monkeypatch):
    store = Store(str(tmp_path / "store"))
    data = {"title": "历史", "year": 1996}
    source = tmp_path / "source"
    source.write_bytes(canonical(data))
    ref = store.put(source)
    assert ref == {"bytes": len(canonical(data)), "sha256": hashlib.sha256(canonical(data)).hexdigest()}

    def unexpected(*args, **kwargs):
        pytest.fail("a verified existing object must not be staged")

    monkeypatch.setattr("creeperman.store.tempfile.mkstemp", unexpected)
    monkeypatch.setattr("creeperman.store.tempfile.TemporaryDirectory", unexpected)
    assert store.get_json(ref) == data
    assert store.put(source) == ref
    assert store.put_json(data) == ref

    (store.path / store.key(ref)).write_bytes(b"!" * ref["bytes"])
    with pytest.raises(ValueError, match="corrupted"):
        store.put(source)
    with pytest.raises(ValueError, match="fingerprint"):
        store.get_json(ref)


def test_local_put_concurrent_atomic_publish(tmp_path, monkeypatch):
    from creeperman import store as module

    store = Store(str(tmp_path / "store"))
    source = tmp_path / "source"
    source.write_bytes(b"abcd" * 300_000)
    publish = module.publish_new_file
    rendezvous = threading.Barrier(2)

    def simultaneous(a, b):
        rendezvous.wait(timeout=10)
        return publish(a, b)

    if os.name == "nt":
        def no_hardlinks(*args):
            pytest.fail("local objects must publish on Windows volumes without hard links")
        monkeypatch.setattr(os, "link", no_hardlinks)
    monkeypatch.setattr(module, "publish_new_file", simultaneous)
    with ThreadPoolExecutor(2) as pool:
        a, b = list(pool.map(store.put, [source] * 2))
    obj = store.path / store.key(a)
    assert a == b and list(obj.parent.iterdir()) == [obj]
    monkeypatch.undo()
    assert not os.path.samefile(obj, source)
    expected = source.read_bytes()
    source.write_bytes(b"modified after publication")
    result = store.materialize(a, tmp_path / "received")
    assert result.read_bytes() == expected
    result.write_bytes(b"modified by receiver")
    assert obj.read_bytes() == expected


def test_local_put_verifies_a_conflicting_winner(tmp_path, monkeypatch):
    store = Store(str(tmp_path / "store"))

    def conflicting_upload(stage, target):
        target.write_bytes(b"wrong")
        raise FileExistsError(target)

    monkeypatch.setattr("creeperman.store.publish_new_file", conflicting_upload)
    with pytest.raises(ValueError, match="corrupted"):
        store.put_bytes(b"right")
    objects = store.path / "objects"
    assert [obj.read_bytes() for obj in objects.iterdir()] == [b"wrong"]


def test_failed_materialization_never_publishes_partial_data(tmp_path):
    store = Store(str(tmp_path / "store"))
    ref = store.put_json({"key": "value"})
    (store.path / store.key(ref)).write_bytes(b"x" * ref["bytes"])
    destination = tmp_path / "target"
    with pytest.raises(ValueError, match="fingerprint"):
        store.materialize(ref, destination)
    assert not destination.exists()
    assert not list(tmp_path.glob(".download-*"))


def test_concurrent_materialize_never_replaces_winner(tmp_path, monkeypatch):
    from creeperman import store as module

    store = Store(str(tmp_path / "objects"))
    refs = [store.put_json(value) for value in ("first", "second")]
    dst = tmp_path / "export"
    publish = module.publish_new_file
    rendezvous = threading.Barrier(2)

    def simultaneous(stage, target):
        rendezvous.wait(timeout=10)
        publish(stage, target)

    def attempt(ref):
        try:
            store.materialize(ref, dst)
        except FileExistsError:
            return None
        return ref

    monkeypatch.setattr(module, "publish_new_file", simultaneous)
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(attempt, refs))
    assert results.count(None) == 1
    winner, = (result for result in results if result is not None)
    assert hashlib.sha256(dst.read_bytes()).hexdigest() == winner["sha256"]
    assert not list(tmp_path.glob(".download-*"))


def test_cold_local_snapshot_reads_the_named_input_once(tmp_path, monkeypatch):
    from pathlib import Path

    store = Store(str(tmp_path / "store"))
    source = tmp_path / "local.cdxj"
    body = b"one pass\n" * 250_000
    source.write_bytes(body)
    original_open = Path.open
    read_sizes = []

    def track(path, *args, **kwargs):
        stream = original_open(path, *args, **kwargs)
        if path == source:
            read = stream.read
            def measured(size):
                chunk = read(size)
                read_sizes.append(len(chunk))
                return chunk
            stream.read = measured
        return stream

    monkeypatch.setattr(Path, "open", track)
    from creeperman.jobs import discovery_job
    job = discovery_job(store, source, source_id="fixture", origin_family="synthetic_fixture", fmt="cdxj")
    ref = store.get_json(job["job_ref"])["input"]
    assert read_sizes == [len(body)]
    assert ref == {"bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}
    assert (store.path / store.key(ref)).read_bytes() == body


def test_snapshot_rejects_source_changed_during_read(tmp_path, monkeypatch):
    from pathlib import Path

    store = Store(str(tmp_path / "store"))
    source = tmp_path / "source"
    source.write_bytes(b"old")
    modified = source.stat().st_mtime_ns + 2_000_000_000
    original_open = Path.open

    def replace_after_read(path, *args, **kwargs):
        stream = original_open(path, *args, **kwargs)
        if path == source and args == ("rb",):
            read = stream.read
            def changed(size):
                chunk = read(size)
                with original_open(source, "wb") as writer:
                    writer.write(b"new")
                os.utime(source, ns=(modified, modified))
                return chunk
            stream.read = changed
        return stream

    monkeypatch.setattr(Path, "open", replace_after_read)
    with pytest.raises(ValueError, match="source changed"):
        store.put(source, snapshot=True)
    assert not list((store.path / "objects").iterdir())
