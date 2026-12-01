import pytest

duckdb = pytest.importorskip("duckdb")

from creeperman.local_transfer import _load_capture_indexes
from creeperman.store import Store


def test_many_shards_keep_original_ordinals_including_shared_indexes(tmp_path):
    store = Store(str(tmp_path / "objects"))
    sources, indexes, expected = [], [], []
    for i in range(16):
        source = {"job_id": str(i)}
        path = tmp_path / "projection"
        hostname = f"www.h{i % 7}.example.org"
        raw = b"" if i % 5 == 0 else f"1\t1997\t{hostname}\n3\t1999\t{hostname}\n".encode()
        path.write_bytes(raw)
        ref = store.put(path)
        sources.append(source)
        indexes.append({**source, "index": ref})
        if raw:
            expected.extend([(i, 1, 1997, hostname), (i, 3, 1999, hostname)])
    with duckdb.connect() as db:
        db.execute("CREATE TEMP TABLE captures(shard INTEGER,line INTEGER,year INTEGER,hostname VARCHAR)")
        _load_capture_indexes(db, store, sources, indexes, tmp_path)
        assert db.execute("SELECT * FROM captures ORDER BY shard,line").fetchall() == expected
        indexes[-1]["job_id"] = "wrong"
        with pytest.raises(ValueError, match="belongs to another shard"):
            _load_capture_indexes(db, store, sources, indexes, tmp_path)
        indexes[-1]["job_id"] = sources[-1]["job_id"]
        broken = indexes[2]["index"]
        (store.path / store.key(broken)).write_bytes(b"X" * broken["bytes"])
        with pytest.raises(ValueError, match="fingerprint mismatch"):
            _load_capture_indexes(db, store, sources, indexes, tmp_path)


def test_mixed_projection_encoding_preserves_file_boundaries_and_validation(tmp_path):
    store = Store(str(tmp_path / "objects"))
    sources = [{"job_id": str(i)} for i in range(10)]
    simple = store.put_bytes(b"1\t1997\twww.example.org\n")
    # Older/foreign TSV includes a quoted value and no terminating newline.
    quoted = store.put_bytes(b'9\t1999\t"www.other.org"')
    indexes = [{**source, "index": simple} for source in sources]
    indexes[3]["index"] = quoted
    with duckdb.connect() as db:
        db.execute("CREATE TEMP TABLE captures(shard INTEGER,line INTEGER,year INTEGER,hostname VARCHAR)")
        _load_capture_indexes(db, store, sources, indexes, tmp_path)
        assert db.execute("SELECT count(*) FROM captures").fetchone() == (10,)
        assert db.execute("SELECT * FROM captures WHERE shard=3").fetchone() == (3, 9, 1999, "www.other.org")
        indexes[3]["index"] = store.put_bytes(b"bad\t1999\twww.other.org\n")
        with pytest.raises(duckdb.Error):
            _load_capture_indexes(db, store, sources, indexes, tmp_path)


def test_selected_original_verified_including_unselected_tail(tmp_path):
    from creeperman.local_transfer import _indexed_rows

    store = Store(str(tmp_path / "objects"))
    body = b'\r\n- 19990405122345 {"url":"http://h.example/"}\ra trailing line\n'
    ref = store.put_bytes(body)
    selection = [(0, 2, 1999, "h.example")]
    assert [(n, r["original_url"]) for n, r in _indexed_rows(store, ref, selection)] == [(2, "http://h.example/")]
    (store.path / store.key(ref)).write_bytes(body[:-4] + b"bad!")
    with pytest.raises(ValueError, match="fingerprint mismatch"):
        list(_indexed_rows(store, ref, selection))
