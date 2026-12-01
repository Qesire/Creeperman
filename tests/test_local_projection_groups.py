from concurrent.futures import ThreadPoolExecutor
import hashlib
import sqlite3

import pytest

from creeperman.core import canonical
from creeperman.jobs import discovery_job
from creeperman.local_transfer import EdgeActivities
from creeperman.store import Store


def make_envelope(store, path, number, family="fixture"):
    path.write_text(f'- 19990102000000 {{"url":"http://s{number}.example.org/"}}\n', encoding="ascii")
    return discovery_job(store, path, source_id=family, origin_family="synthetic_fixture", fmt="cdxj")


@pytest.mark.parametrize("count", [12, 140])
def test_overlapping_groups_publish_once_and_preserve_identity(tmp_path, count):
    store = Store(str(tmp_path / "store"))
    edge = EdgeActivities(store)
    path = tmp_path / "source.cdxj"
    groups = [[make_envelope(store, path, number, family) for number in numbers]
              for family, numbers in (("first", range(count)), ("second", range(count - 1, -1, -1)))]
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(edge.index_group_with_work, groups))
    for inputs, measured in zip(groups, results, strict=True):
        assert [index["job_id"] for index, _ in measured] == [item["job_id"] for item in inputs]
    assert sum(work.indexed_rows is not None for result in results for _, work in result) == count
    ids = set()
    for n, ((first, _), (second, _)) in enumerate(zip(results[0], reversed(results[1]), strict=True)):
        expected = f"1\t1999\ts{n}.example.org\n".encode()
        ref = {"sha256": hashlib.sha256(expected).hexdigest(), "bytes": len(expected)}
        assert {**first, "job_id": second["job_id"]} == second
        assert first["job_id"] != second["job_id"] and first["index"] == ref
        ids.add(first["job_id"])
    assert len(ids) == count


def test_interrupted_group_publishes_only_completed_transactions(tmp_path, monkeypatch):
    store = Store(str(tmp_path / "store"))
    edge = EdgeActivities(store)
    inputs = [make_envelope(store, tmp_path / "shard.cdxj", n) for n in range(35)]
    project = edge.project
    def fail_on_last(source):
        if "s34.example.org" in source.read_text(encoding="ascii"):
            raise RuntimeError("synthetic interruption")
        return project(source)
    with monkeypatch.context() as patch:
        patch.setattr(edge, "project", fail_on_last)
        with pytest.raises(RuntimeError, match="synthetic interruption"):
            edge.index_group_with_work(inputs)
    with sqlite3.connect(store.path / "edge-index.sqlite") as db:
        assert db.execute("SELECT count(*) FROM indexes").fetchone()[0] == 32
    result = edge.index_group_with_work(inputs)
    assert sum(work.indexed_rows is None for _, work in result) == 32
    assert canonical([index for index, _ in result]) == canonical([edge.index(item) for item in inputs])

def test_small_memory_and_large_streamed_projection_keep_the_same_index_and_quarantine(tmp_path):
    store = Store(str(tmp_path / "store"))
    edge = EdgeActivities(store)
    raw = b'- 19990201000000 {"url":"http://one.example.org/"}\r\ninvalid line\r\n'
    measured = []
    for i, pad in enumerate((b"", b" " * 66000)):
        source = tmp_path / f"{i}.cdxj"
        source.write_bytes(raw + pad)
        item = discovery_job(store, source, source_id="fixture", origin_family="synthetic_fixture", fmt="cdxj")
        measured.append(edge.index_with_work(item))
    (small, small_work), (large, large_work) = measured
    assert small_work.indexed_rows == large_work.indexed_rows == 1
    assert small_work.rejected_rows == large_work.rejected_rows == 1
    assert small["job_id"] != large["job_id"]
    assert {**small, "job_id": large["job_id"]} == large
