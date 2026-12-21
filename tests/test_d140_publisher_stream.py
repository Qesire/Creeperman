"""Reuse projected publisher rows without replaying the source parser."""
from contextlib import closing
import hashlib
import pytest
from creeperman.d140 import publisher_stream as stream
from test_d140_publisher_directories import SEARCH, DETAIL, catalogue, book, results

LIBRARY = catalogue(book("Directory"))
YEARS = {2000: "a"*64}
RAW = results("Directory")


def original(url=SEARCH, raw=RAW, at=2):
    return at, dict(url=url, sha256=hashlib.sha256(raw).hexdigest()), raw


class Index:
    def __init__(self):
        self.lookups = []

    def contains(self, *key):
        self.lookups.append(key)
        return False


def harness(tmp_path, **kwargs):
    return stream.project_all(tmp_path/"history", kwargs.pop("index", Index()),
                              years=kwargs.pop("years", YEARS), catalog=kwargs.pop("catalog", LIBRARY),
                              inputs=kwargs.pop("inputs", [original()]), prior=kwargs.pop("prior", set()), **kwargs)


def test_exact_replay_changes_only_settlement(tmp_path, monkeypatch):
    lookup = Index()
    first = harness(tmp_path, index=lookup)
    assert first["counts"]["pending"] == len(lookup.lookups) == 1
    assert first["performance"] == {"parsed": 1}
    receipt, entry, key = first["entries"][0]
    monkeypatch.setattr(stream.pd, "entries", lambda *a, **kw: pytest.fail("second HTML parse"))
    replay = harness(tmp_path, index=lookup, settled=lookup.lookups)
    assert replay["performance"] == {"hits": 1} and len(lookup.lookups) == 1
    assert not replay["entries"] and replay["counts"]["covered"] == 1
    with closing(stream.Projection(tmp_path/"history", None, years=YEARS, catalog=LIBRARY)) as cache:
        assert cache.reuse(SEARCH, receipt["sha256"], key) == [entry]
        with pytest.raises(ValueError, match="different publisher release"):
            cache.reuse(DETAIL, receipt["sha256"], key)
        with cache.db:
            cache.db.execute("UPDATE pages SET digest='x'")
        with pytest.raises(ValueError, match="damaged publisher"):
            cache.reuse(SEARCH, receipt["sha256"], key)


def test_pin_inputs_and_new_baseline(tmp_path):
    harness(tmp_path)
    assert harness(tmp_path, years={2000: "b"*64})["performance"] == {"parsed": 1}
    assert harness(tmp_path, catalog={})["counts"]["entries"] == 0
    at, receipt, raw = original()
    with pytest.raises(ValueError, match="changed publisher original"):
        harness(tmp_path, inputs=[(at, receipt, raw+b"x")])


def test_one_credit_per_key_with_chronological_source_feedback(tmp_path):
    later = SEARCH+"&page=2"
    items = [original(), original(later, at=1)]
    sets = [harness(tmp_path, inputs=order) for order in (items, reversed(items))]
    assert all(r["counts"]["entries"] == 2 and r["counts"]["unique"] == r["counts"]["b_outer"] == 1 for r in sets)
    assert sets[0]["credits"] == sets[1]["credits"]
    assert sets[0]["credits"][later]["units"] == 1 and sets[0]["credits"][SEARCH]["units"] == 0
    assert sets[0]["entries"] == sets[1]["entries"] and sets[0]["entries"][0][0]["url"] == SEARCH
    assert harness(tmp_path, inputs=items, prefer={later})["entries"][0][0]["url"] == later
    with pytest.raises(ValueError, match="duplicate publisher page"):
        harness(tmp_path, inputs=items+items)
