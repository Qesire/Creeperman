"""Fast feed turns still require live custody, chronological credit and queue order."""
import os

import pytest

from creeperman.d140 import publisher_stream, publisher_discovery as d
from creeperman.d140.common import database, decode, fingerprint, save
from d140_support import responses
from test_d140_publisher_directories import BOOKS, book, catalogue
from test_d140_publisher_discovery import ROOT, url
from test_d140_publisher_feed import content, make, setup, store, take


def edit(root, uri, **values):
    path = root/"print"/(fingerprint(uri)+".json")
    save(path, dict(decode(path.read_bytes()), **values), replace=True)


def test_idle_rechecks_original_and_predecessor_even_with_same_size_and_mtime(tmp_path, monkeypatch):
    hub, w, pc, out, _ = setup(tmp_path)
    store(tmp_path, ROOT, content(1))
    store(tmp_path, url(2), content(2))
    f = make(tmp_path, hub, responses(), acquire=False)
    for left in (1, 0):
        report = f.tick()
        assert report["created"] == 1 and report["waiting_inputs"] == left
        take(w, pc, out, hub)
    verify = f.tick()
    assert verify["state"] == "awaiting_input" and verify["pages"] == 2
    with monkeypatch.context() as patch:
        patch.setattr(d, "discover", lambda *a, **kw: pytest.fail("rescanned unchanged graph"))
        patch.setattr(d, "coverage", lambda *a: pytest.fail("recomputed unchanged coverage"))
        assert f.tick() == verify
    ref, raw = d._receipt(tmp_path, "print", ROOT)
    path = tmp_path/"print"/(ref["sha256"]+".body")
    stat = path.stat()
    path.write_bytes(raw[:-1]+b"!")
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    damaged = f.tick()
    assert damaged["state"] == "review_needed" and damaged["pages"] == 0
    path.write_bytes(raw)
    assert f.tick() == verify
    edit(tmp_path, ROOT, code=503)
    assert f.tick()["pages"] == 0
    edit(tmp_path, ROOT, code=200)
    assert f.tick() == verify
    store(tmp_path, url(3), content(3))
    assert f.tick()["created"] == 1
    take(w, pc, out, hub)
    assert f.tick()["state"] == "exhausted"
    w.close()


def test_only_append_new_credit_until_earlier_observations_change(tmp_path, monkeypatch):
    hub, _, _, _, _ = setup(tmp_path)
    store(tmp_path, ROOT, content(1))
    store(tmp_path, url(2), content(2))
    edit(tmp_path, ROOT, at=1)
    edit(tmp_path, url(2), at=2)
    f = make(tmp_path, hub, responses(), acquire=False)
    sizes = []
    project = publisher_stream.project_all

    def count(*args, inputs, **kw):
        rows = list(inputs)
        sizes.append(len(rows))
        return project(*args, inputs=rows, **kw)

    monkeypatch.setattr(publisher_stream, "project_all", count)

    def prices():
        refs = {}
        state = f._read(refs)
        return f._prices(state, f._books(), refs)

    first = prices()
    assert first[ROOT]["units"] == first[url(2)]["units"] == 1
    first[ROOT]["units"] = 999
    assert prices()[ROOT]["units"] == 1 and sizes == [2]
    store(tmp_path, url(3), content(3).replace(b"site3.Example", b"site1.Example"))
    edit(tmp_path, url(3), at=3)
    assert prices()[url(3)]["units"] == 0 and sizes == [2, 1]
    # Same bodies and traversal, earlier on-disk timestamp and a page-only GET time.
    edit(tmp_path, url(3), at=0, page_get_ns=2_000_001)
    reordered = prices()
    assert reordered[url(3)]["units"] == 1 and reordered[ROOT]["units"] == 0
    assert reordered[url(3)]["elapsed_ms"] == 3 and sizes == [2, 1, 3]
    edit(tmp_path, url(3), code=404)
    assert prices()[ROOT]["units"] == 1 and sizes[-1] == 2
    (tmp_path/"print"/(fingerprint(BOOKS)+".json")).unlink()
    assert f.tick()["state"] == "missing_inputs"
    store(tmp_path, BOOKS, ("<title>Books - pastinter.net directory</title><table>"+
                           book("Other")+"</table>").encode())
    assert all(c["units"] == 0 for c in prices().values()) and sizes[-2:] == [2, 2]
    state = f._read()
    edit(tmp_path, ROOT, code=404)
    with pytest.raises(ValueError, match="changed after traversal"):
        f._prices(state, catalogue(book("Other")))


def test_admission_keeps_order_across_lookup_batches(tmp_path):
    hub, _, _, _, _ = setup(tmp_path)
    f = make(tmp_path, hub, responses(), acquire=False)
    catalog = f._books()
    edition = fingerprint([f.version, catalog])
    pages = {}
    keys = []
    for i in range(515):
        uri = url(i+1)
        pages[i] = dict(url=uri, kind="search", sha256=fingerprint(i))
        if i in (255, 256, 513):
            raw = b"<title>empty</title>"
            store(tmp_path, uri, raw)
            pages[i]["sha256"] = d._receipt(tmp_path, "print", uri)[0]["sha256"]
        keys.append(fingerprint([uri, pages[i]["sha256"], edition]))
    with database(hub.path, write=True) as db:
        db.executemany("INSERT INTO publisher_inputs VALUES (?,NULL,0)",
                       ((k,) for i, k in enumerate(keys) if i not in (255, 256, 513)))
    counts = dict(checked=0, entries=0, created=0, without_entries=0)
    assert f._admit(dict(pages=pages), catalog, 2, counts) == 1
    assert counts["checked"] == counts["without_entries"] == 2
    with database(hub.path) as db:
        admitted = {r[0] for r in db.execute("SELECT page FROM publisher_inputs")}
        assert set(keys)-admitted == {keys[513]}
