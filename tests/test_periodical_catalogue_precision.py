"""Keep the original catalogue page, document offsets and publication precision."""
from copy import deepcopy
import hashlib
import pytest

from d140_periodical_support import document, page
from test_d140_periodical import setup, emitted, KIND
from creeperman.d140 import periodical, periodical_v2
from creeperman.d140.common import decode


def test_partial_dates_and_null_format_keep_original_positions(tmp_path):
    producer, _, _ = setup(tmp_path)
    docs = [document("day"), document("unusable", format=None), document("month", date="1999-06"),
            document("year", date="1999"), document("zero", date="1999-00-00"),
            document("zero-day", date="1999-06-00"), document("bad-month", date="1999-13"),
            document("bad-day", date="1999-02-31"), document("wrong-year", date="1998"),
            document("restricted", date="1999", collection=["inlibrary"]), document("last")]
    raw = page(*docs)
    result = producer.tick(lambda url: raw, demand=100)
    selected = emitted(producer, result)
    assert {s["doc_index"] for s in selected} == {0, 2, 3, 4, 5, 10}
    assert result["diagnostics"]["other_exclusions"] == 5
    for row in selected:
        assert row["date"] == docs[row["doc_index"]]["date"]
        assert row["query_sha256"] == hashlib.sha256(raw).hexdigest()
        assert periodical_v2._date(row, row["date"]) is not None
        assert periodical_v2._date(row, "1998") is None
    entry = decode((producer.directory / result["feed"]).read_bytes().splitlines()[0])["source"]
    changed = deepcopy(entry)
    changed["edition"]["date"] = "1999-02"
    with pytest.raises(ValueError, match="not bound"):
        periodical.validate_source(changed, KIND, pages=producer.pages)


def test_null_format_does_not_discard_valid_neighbours(tmp_path):
    producer, _, _ = setup(tmp_path)
    raw = page(document("one"), document("bad", format=None), document("two"))
    selected = emitted(producer, producer.tick(lambda url: raw, demand=20))
    assert {(v["id"], v["doc_index"]) for v in selected} == {("one", 0), ("two", 2)}
    assert all(v["query_sha256"] == hashlib.sha256(raw).hexdigest() for v in selected)


@pytest.mark.parametrize("stamp,metadata,ok", [
    ("1999", "1999", True), ("1999-06", "1999-06", True),
    ("1999-06", "1999-05", False), ("1999", "1998", False),
])
def test_partial_publication_still_requires_matching_raw_metadata(tmp_path, stamp, metadata, ok):
    pytest.importorskip("zstandard")
    from d140_document_support import Documents, ia_metadata
    from test_d140_documents import unpack
    producer, _, _ = setup(tmp_path)
    event = producer.tick(lambda url: page(document(date=stamp)), demand=10)
    source = decode((producer.directory / event["feed"]).read_bytes().splitlines()[0])["source"]
    fleet = Documents(tmp_path / "doc")
    fleet.submit(source, periodical_pages=producer.pages)
    body = b"Web: www.direct.org\n"
    doc = ia_metadata("issue-1999", "Weekly news", body, date=metadata)
    result = fleet.collect(doc, body)
    if not ok:
        assert result["state"] == "blocked" and not fleet.pending()
        return
    assert result["state"] == "complete"
    row, = unpack(fleet)
    record = row["record"]
    assert record["publication_year"] == 1999 and record["publication_date"] == stamp
    assert record["observed_year"] is None and not record["year_evidence_for_target"]


def test_year_alone_reaches_existing_writer_without_annual_queries(tmp_path):
    pytest.importorskip("zstandard")
    from d140_document_support import Documents, ia_metadata, ref
    from test_d140_local import current, start
    from test_d140_printed_sites import _context
    from creeperman.d140 import edition_awards, local, printed_sites
    from creeperman.d140.common import fingerprint, save, sha
    producer, _, _ = setup(tmp_path / "catalogue")
    doc = document(date="1999")
    del doc["year"]  # One explicit date suffices without a duplicate numeric field.
    event = producer.tick(lambda url: page(doc), demand=10)
    source = decode((producer.directory / event["feed"]).read_bytes().splitlines()[0])["source"]
    _, settings, inbox = start(tmp_path / "authority", cold=False, records=256)
    settings["pool_policies"] = True
    fleet = Documents(tmp_path / "fixture", limits=inbox.limits)
    fleet.submit(source, periodical_pages=producer.pages)
    text = b"Web: www2.example.org\nEmail: news@mail.org\n" + b" " * 2200
    meta = ia_metadata("issue-1999", "Weekly news", text, date="1999")
    assert fleet.collect(meta, text)["state"] == "complete"
    settings["source_review"]["rules"][0]["input_sha256"] = ref(text)["sha256"]
    inbox.pull(fleet.central, {"w": fleet.box})
    batch, = local.consume(inbox, settings, processes=1)["batches"]
    item = edition_awards.packet(inbox, batch["batch_id"], batch["review_version"])
    with _context(settings, inbox) as context:
        plan = printed_sites.compile_plan(item, context, sha(inbox.root / "authority/frozen.json"), set())
        entry, = plan["entries"]
        assert entry["witness"]["publication_date"] == "1999"
        assert plan["review_cost"]["requests"] == 0
    path = tmp_path / "approved" / (fingerprint(plan) + ".json")
    save(path, plan)
    assert edition_awards.settle(inbox, settings, path, fence=lambda: None)["net"] == 1
    assert set(current(inbox.root)) == {("www2.example.org", 1999)}
    assert not edition_awards.settle(inbox, settings, path, fence=lambda: None)


@pytest.mark.parametrize("stamp", ["1999-00", "1999-01-01/2000", "1999-02-29", "1999-13-00", "1998"])
def test_no_invalid_or_cross_year_dates(stamp):
    assert not periodical._publication_stamp(stamp, 1999)
