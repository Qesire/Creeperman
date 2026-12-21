"""A boot-local receipt is for the same verified bytes, never a replacement snapshot."""
import hashlib
import os
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import pytest

from creeperman.d140 import history


def test_old_queue_replaced_while_preserving_size_mtime(tmp_path, monkeypatch):
    p = tmp_path / "history.sqlite"
    p.write_bytes(b"prior")
    st = p.stat()
    cache = tmp_path / "checked"
    ref = {"bytes": 5, "sha256": hashlib.sha256(p.read_bytes()).hexdigest()}
    original = history.checked
    calls = []

    def count(*args):
        calls.append(1)
        return original(*args)

    monkeypatch.setattr(history, "checked", count)
    with ThreadPoolExecutor(2) as pool:
        assert list(pool.map(lambda _: history._open_history(p, ref, cache), range(2))) == [p, p]
    linux = os.name == "posix" and Path("/proc/sys/kernel/random/boot_id").is_file()
    assert len(calls) == (1 if linux else 2)
    another = tmp_path / "new"
    another.write_bytes(b"later")
    os.utime(another, ns=(st.st_atime_ns, st.st_mtime_ns))
    os.replace(another, p)
    with pytest.raises(ValueError):
        history._open_history(p, ref, cache)
    assert len(calls) == (2 if linux else 3)
