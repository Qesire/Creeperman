import hashlib
import json

import pytest

from creeperman import optical_catalog as oc
from creeperman.source_frontier import Frontier
from creeperman.sources import records


ROOT = "http://cd.textfiles.com/disc/"
CUSTOM = b"""<title>CD.TEXTFILES.COM: The Collection</title><a href="../directory.html">Up</a>
<table><tr><td>Name of CD-ROM and Year<td>Number of Files<td>Size in Bytes
<tr><td><a href="disc01">First disc</a><td>42<td>100
<tr><td><a href="disc02">Second disc</a><td>14<td>25</table>"""
INDEX = b"""<title>Index of /disc/disc01</title>
<a href="../">Parent Directory</a>
<a href="AmigaReport/">AmigaReport/</a>
<a href="AmigA%20News/">AmigA News/</a>
<a href="AmigaGuide">AmigaGuide</a>
<a href="Media.iso">Media.iso</a>
<a href="odd">odd</a>
<a href="?C=N;O=D">Name</a>
<a href="/other/branch/">Outside</a>
<a href="https://external.test/data/">Off mirror</a>
<a href="%2e%2e/other/">Escaped parent</a>
<a href="x%252f..%252f/">Nested escape</a>"""


@pytest.fixture
def frontier(tmp_path):
    f = Frontier(tmp_path / "queue.sqlite")
    oc.initialize(f, [ROOT])
    try:
        yield f
    finally:
        f.close()


def state(f, url):
    return f.db.execute("SELECT state FROM optical_tasks WHERE url=?", (url,)).fetchone()[0]


def test_collection_uses_table_schema_and_reuses_saved_child_with_no_get(frontier):
    f = frontier
    with f.db:
        # Previously stored slashless receipt, as in the production root audit.
        f.import_document_bytes(INDEX, "html", ROOT+"disc01", "saved-index")
        oc.register_lead(f, ROOT, snapshot=CUSTOM)
    result = oc.process_saved(f, 10)
    assert result["directories"] == 2 and result["references"] == 0
    assert state(f, ROOT+"disc02/") == state(f, ROOT+"disc01/AmigaReport/") == "queued"
    assert state(f, ROOT+"disc01/AmigA%20News/") == "queued"
    assert oc.summary(f)["edge_kinds"] == {"directory":4, "member":1, "asset":1, "probe":1}
    with f.db:
        oc.register_lead(f, ROOT, snapshot=CUSTOM)
    assert oc.process_saved(f, 10)["processed"] == 0


def test_member_reference_provenance_retained_across_changed_snapshots(frontier, tmp_path):
    f = frontier
    a = b'<a href="http://old.example/initial?x=y">Legacy</a>'
    b = b'<a href="http://second.example/data.cdx.gz">Other</a>'
    with f.db:
        oc.register_lead(f, ROOT, snapshot=b'<h1>Index of /disc/</h1><a href="listing.htm">list</a>')
    assert oc.process_saved(f, 2)["directories"] == 1
    url = ROOT+"listing.htm"
    for raw in (a, b, b):
        with f.db:
            oc.register_response(f, url, raw, "text/html")
        oc.process_saved(f, 10)
    assert state(f, url) == "parsed"
    assert f.db.execute("SELECT count(*) FROM source_candidates").fetchone()[0] == 0
    assert oc.summary(f)["reference_observations"] == 2
    f.export(tmp_path/"out")
    exported = list(records(tmp_path/"out"/"historical_reference_seeds.jsonl","observations"))
    assert len(exported) == 2
    for _, row, err in exported:
        assert err is None and row["observed_year"] is None and row["evidence_tier"] == "B_seed_only"
        assert row["source_sha256"] in {hashlib.sha256(x).hexdigest() for x in (a, b)}
        assert row["source_locator"]["member_url"] == url and row["source_locator"]["locator"] == "1:0"


def test_local_json_recurses_and_bad_source_does_not_strand_queue(frontier):
    f = frontier
    source = {"entries":[{"href":"AmigaReport/", "type":"directory"}, {"href":"order.GUIDE","type":"file"}]}
    busted = {"entries":[{"href":"partially/", "type":"directory"}, {"type":"file"}]}
    with f.db:
        oc.register_lead(f, ROOT+"d01", snapshot=json.dumps(busted).encode())
        oc.register_lead(f, ROOT+"d02", snapshot=json.dumps(source).encode())
        oc.register_lead(f, ROOT+"d03", snapshot=b"<title>403 Forbidden</title><a href='sink/'>sink/</a>")
        oc.register_lead(f, ROOT+"d04", snapshot=b'{"links":12}')
    r = oc.process_saved(f, 10)
    assert r["invalid"] == 3 and r["directories"] == 1
    assert oc.summary(f)["edge_kinds"] == {"member":1,"directory":1}
    assert state(f, ROOT+"d02/AmigaReport/") == "queued"
    with f.db:
        oc.register_response(f, ROOT+"d02/order.GUIDE", b"@database old\nOn http://site.example/item.", "text/plain")
        oc.register_response(f, ROOT+"d02/AmigaReport/", json.dumps(source).encode(), "application/json")
    r = oc.process_saved(f, 5)
    assert r["members"] == r["references"] == r["invalid"] == 1
    assert f.db.execute("SELECT locator FROM optical_edges WHERE child LIKE '%/AmigaReport/'").fetchone()[0] == "entries[0]"


def test_scope_case_ports_parent_encoded_fragment_and_opaque(frontier):
    f = frontier
    for url in ("https://different.example/a", "http://site.test/private/", ROOT+"%2e%2e/other",
                ROOT+"test%2Fother", ROOT+".%5Cother", ROOT+"path?a=b", ROOT+"a#top",
                ROOT.replace("/disc/",":444/disc/"), ROOT.replace("disc","DISC")):
        with pytest.raises(ValueError):
            oc.register_lead(f, url)
    with f.db:
        oc.register_lead(f, ROOT+"case A", snapshot=INDEX)
    oc.process_saved(f, 2)
    with f.db:
        oc.register_response(f, ROOT+"case%20A/odd", b"\x00binary", "application/octet-stream")
    assert oc.process_saved(f, 4)["opaque"] == 1
