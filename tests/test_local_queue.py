from copy import deepcopy
import hashlib

import pytest

from creeperman.local_queue import export_pending, publish_queue
from creeperman.store import Store


@pytest.mark.parametrize("raw", [b"", b"x", b"abcdefgh"])
def test_single_object_boundary_keeps_v1_shape(tmp_path, monkeypatch, raw):
    monkeypatch.setattr("creeperman.local_queue.MAX_OBJECT", 8)
    store = Store(str(tmp_path / "objects"))
    schema, ref, n = publish_queue(store, tmp_path / "spool", [raw] if raw else [])
    assert (schema, n) == ("local-transfer-ack-v1", int(bool(raw)))
    assert ref == {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}


@pytest.mark.parametrize("damage", ["absent", "dropped", "reordered", "corrupt", "size", "whole_sha"])
def test_broken_multipart_never_publishes(tmp_path, monkeypatch, damage):
    monkeypatch.setattr("creeperman.local_queue.MAX_OBJECT", 8)
    store = Store(str(tmp_path / "objects"))
    schema, ref, _ = publish_queue(store, tmp_path / "spool", [b"abcdefghABCDEFGH1234"])
    assert [part["bytes"] for part in ref["parts"]] == [8, 8, 4]
    ref = deepcopy(ref)
    parts = ref["parts"]
    second = store.path / store.key(parts[1])
    if damage == "absent":
        second.unlink()
    elif damage == "dropped":
        del parts[1]
    elif damage == "reordered":
        parts[0], parts[1] = parts[1], parts[0]
    elif damage == "corrupt":
        second.write_bytes(b"!" * 8)
    elif damage == "size":
        ref["bytes"] -= 1
    else:
        ref["sha256"] = "0" * 64
    destination = tmp_path / "export"
    with pytest.raises((ValueError, FileNotFoundError)):
        export_pending(store, {"schema": schema, "pending_queue": ref}, destination)
    assert not destination.exists()
    assert not list(tmp_path.glob(".queue-*"))
