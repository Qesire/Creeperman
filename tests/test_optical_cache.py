import hashlib
import json

import pytest

from creeperman.optical_cache import OpticalCache, main


def sha(body):
    return hashlib.sha256(body).hexdigest()


def test_cache_lru_quota_repeat_and_restart(tmp_path):
    a, b, c = b"aaaa", b"bbbb", b"cccc"
    with OpticalCache(tmp_path, max_bytes=8) as cache:
        with cache.batch():
            assert cache.put(sha(a), a) and cache.put(sha(b), b)
        assert cache.read(sha(a), len(a)) == a
        assert cache.put(sha(a), a)
        assert cache.put(sha(c), c)
        assert cache.hints() == [sha(c), sha(a)]
    with OpticalCache(tmp_path, max_bytes=8) as resumed:
        assert resumed.read(sha(b), 4) is None
        assert resumed.read(sha(c), 4) == c
        assert not resumed.put(sha(b"too-large"), b"too-large")
    with OpticalCache(tmp_path, max_bytes=4) as smaller:
        assert smaller.hints() == [sha(c)]
    with OpticalCache(tmp_path, max_bytes=0) as disabled:
        assert not disabled.hints() and not disabled.put(sha(a), a)


def test_indexed_replica_is_verified_in_place_and_survives_eviction(tmp_path):
    originals = tmp_path / "originals"
    originals.mkdir()
    body = b"annual guide"
    p = originals / "guide"
    p.write_bytes(body)
    with OpticalCache(tmp_path / "state", max_bytes=len(body)) as cache:
        assert cache.import_file(p)
        assert cache.put(sha(body), body)
        other = b"z" * len(body)
        assert cache.put(sha(other), other)
        assert cache.read(sha(body), len(body)) == body
        assert cache.db.execute("SELECT count(*) FROM blobs").fetchone()[0] == 1
        p.write_bytes(b"w" * len(body))
        # A stale local locator must never supply replacement bytes under its previous SHA.
        assert cache.read(sha(body), len(body)) is None
        assert sha(body) not in cache.hints()
        assert cache.import_file(p)
        elsewhere = p.rename(originals / "newname")
        assert cache.read(sha(b"w" * len(body)), len(body)) is None
        assert cache.import_file(elsewhere)
        assert elsewhere.read_bytes() == b"w" * len(body)


def test_truncated_or_corrupt_copy_falls_back_to_indexed_source(tmp_path):
    p = tmp_path / "original"
    good = b"the retained original"
    p.write_bytes(good)
    digest = sha(good)
    with OpticalCache(tmp_path / "state") as cache:
        assert cache.import_file(p) and cache.put(digest, good)
        for bad in (b"x" * len(good), b"x"):
            with cache.db:
                cache.db.execute("UPDATE blobs SET body=? WHERE sha=?", (bad, digest))
            assert cache.read(digest, len(good)) == good
            assert cache.db.execute("SELECT count(*) FROM blobs").fetchone()[0] == 0
            assert cache.put(digest, good)
        p.unlink()
        cache.db.execute("DELETE FROM blobs WHERE sha=?", (digest,))
        assert cache.read(digest, len(good)) is None
        assert not cache.hints()
        assert cache.db.execute("SELECT used FROM cache_state").fetchone()[0] == 0


def test_manifest_can_read_unadvertised_original_and_index_zero_copy_cli(tmp_path, capsys):
    archive = tmp_path / "archive"
    state = tmp_path / "worker"
    archive.mkdir()
    for i in range(70):
        (archive / f"{i:02}.guide").write_bytes(f"{i:02}".encode())
    main(["--state", str(state), "--cache-mib", "0", "index", str(archive)])
    result = json.loads(capsys.readouterr().out)
    assert result == {"accepted_files": 70, "skipped_files": 0, "indexed_objects": 70,
                      "retained_objects": 0, "retained_bytes": 0}
    with OpticalCache(state, max_bytes=0) as cache:
        assert len(cache.hints()) == 64 and sha(b"00") not in cache.hints()
        assert cache.read(sha(b"00"), 2) == b"00"
        assert cache.hints(1) == [sha(b"00")]
    main(["--state", str(state), "seed", str(archive / "00.guide")])
    assert json.loads(capsys.readouterr().out)["retained_bytes"] == 2
    (archive / "00.guide").unlink()
    with OpticalCache(state) as cache:
        assert cache.read(sha(b"00"), 2) == b"00"


def test_invalid_digest_size_and_batch_rollback(tmp_path):
    with OpticalCache(tmp_path) as cache:
        with pytest.raises(ValueError):
            cache.put("../object", b"object")
        with pytest.raises(ValueError):
            cache.put(sha(b"one"), b"two")
        with pytest.raises(ValueError):
            cache.read(sha(b"abc"), -1)
        with pytest.raises(TypeError):
            with cache.batch():
                cache.put(sha(b"abc"), b"abc")
                raise TypeError("failed batch")
        assert not cache.hints()


def test_symlink_replacement_falls_back_without_reading_other_file(tmp_path):
    source, target = tmp_path / "index", tmp_path / "other"
    source.write_bytes(b"old")
    target.write_bytes(b"old")
    with OpticalCache(tmp_path / "state", max_bytes=0) as cache:
        assert cache.import_file(source)
        source.unlink()
        try:
            source.symlink_to(target)
        except OSError:
            pytest.skip("creating symlinks is unavailable to this account")
        assert cache.read(sha(b"old"), 3) is None
        assert not cache.import_file(source)
        assert target.read_bytes() == b"old"


def test_reindex_changed_path_drops_stale_hint_but_keeps_verified_copy(tmp_path):
    source = tmp_path / "release"
    source.write_bytes(b"edition-A")
    with OpticalCache(tmp_path / "state") as cache:
        assert cache.import_file(source)
        assert cache.import_file(source, copy=True)
        source.write_bytes(b"edition-B")
        assert cache.import_file(source)
        assert cache.read(sha(b"edition-A"), 9) == b"edition-A"
        assert cache.read(sha(b"edition-B"), 9) == b"edition-B"


def test_received_original_heals_existing_damaged_blob(tmp_path):
    body = b"prior disk damage"
    digest = sha(body)
    with OpticalCache(tmp_path, max_bytes=len(body)) as cache:
        cache.put(digest, body)
        cache.db.execute("UPDATE blobs SET body=? WHERE sha=?", (b"?", digest))
        cache.put(digest, body)
        assert cache.read(digest, len(body)) == body
        cache.db.execute("DELETE FROM blobs WHERE sha=?", (digest,))
        cache.put(digest, body)
        assert cache.read(digest, len(body)) == body
        assert cache.db.execute("SELECT used FROM cache_state").fetchone()[0] == len(body)


def test_worker_degrades_for_corrupt_cache_and_preserves_required_errors(tmp_path, capsys):
    import sqlite3
    from creeperman.optical_cache import WorkerCache

    broken = tmp_path / "optical-bodies.sqlite"
    broken.write_bytes(b"not a database")
    with WorkerCache(tmp_path) as optional:
        assert optional.hints() == []
        with optional.batch():
            assert optional.read(sha(b"test"), 4) is None
            assert not optional.put(sha(b"test"), b"test")
        assert capsys.readouterr().err.count("cache unavailable") == 1
        with pytest.raises(sqlite3.OperationalError, match="outbox"):
            with optional.batch():
                raise sqlite3.OperationalError("outbox failure")
        broken.unlink()
        optional.retry_at = 0
        with optional.batch():
            assert optional.put(sha(b"test"), b"test")
        assert optional.read(sha(b"test"), 4) == b"test"


def test_worker_does_not_wait_for_busy_cache_writer(tmp_path, capsys):
    from creeperman.optical_cache import WorkerCache

    with OpticalCache(tmp_path) as writer, WorkerCache(tmp_path) as optional:
        assert optional.hints() == []
        with writer.batch(), optional.batch():
            assert not optional.put(sha(b"body"), b"body")
        assert "cache unavailable" in capsys.readouterr().err
