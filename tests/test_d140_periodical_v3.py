import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, edition, ref
from d140_support import config
from test_d140_documents import unpack

from creeperman.d140 import edition_upgrade, native, ocr, periodical_v3 as v3, replay
from creeperman.d140.common import MIB, database

DEEP = b"http://a . b . c . d . e . f . g . h . i . com . org"
LABELS = ocr.load_labels()[1]


def observations(body):
    return list(v3.rows((body, {"source_file": "scan", "year": 1999}, 0, LABELS)))


def test_rated_website_occurrence_survives_an_earlier_advertising_mention():
    body = (b"Anzeige\nhttp://www.acme.com/\n\n"
            b"So werten wir die Websites:\n\nAcme\n\nTest.\n\n"
            b"http://www.acme.com/\nBesonderes: News\nInhalt: A Aufbau: B Aktualitat: C\n")
    (_, value), = ocr.observations(v3.Packet((body, {"source_file": "scan", "year": 1999,
                                                       "field_date": "1999-01-01"}, 0, LABELS)))
    row = value["ocr"]
    assert value["kind"] == "periodical_reference" and value["observed_year"] is None
    assert value["year_evidence_for_target"] is False
    offset = body.rindex(b"http://www.acme.com/")
    assert row["byte_offset"] == offset and row["raw_token"] == "http://www.acme.com"
    assert row["literal_url"] == "http://www.acme.com/"
    assert row["entry_relation"] == "reviewed_website"
    assert row["entry_context"].encode() == (
        b"Acme\n\nTest.\n\nhttp://www.acme.com/\nBesonderes: News\nInhalt: A Aufbau: B Aktualitat: C\n")
    assert row["entry_context_locator"] == f"scan:byte:{body.index(b'Acme')}-{len(body)}"
    assert not row["entry_context"].startswith("Anzeige")


def test_distinct_review_occurrences_survive_hostname_level_deduplication():
    entry = (b"Acme\n\nTest.\n\nhttp://www.acme.com/\n"
             b"Besonderes: News\nInhalt: A Aufbau: B Aktualitat: C\n\n")
    body = b"So werten wir die Websites:\n\n" + entry * 2
    rows = observations(body)
    assert len(rows) == 2
    assert [row["byte_offset"] for row in rows] == [
        body.index(b"http://www.acme.com/"), body.rindex(b"http://www.acme.com/")]
    assert all(row["entry_relation"] == "reviewed_website" for row in rows)
    assert len({row["locator"] for row in rows}) == 2


@pytest.mark.parametrize("raw,host", [
    (DEEP, "a.b.c.d.e.f.g.h.i.com.org"),
    (b"http://" + b"a . " * 125 + b"com", "a." * 125 + "com"),
    (b"https://www." + b"b" * 63 + b" . org", "www." + "b" * 63 + ".org"),
    (b"https : / / WWW . sub \t. example. org", "www.sub.example.org"),
    (b"www2.\r\n  example . net", "www2.example.net"),
    (b"http://www2 . com", "www2.com"), (b"www23 . org", "www23.org"),
    (b"http://example.org . com", "example.org.com"),
    (b"www . google. com", "www.google.com"),
])
def test_maximal_authority_preserves_original_bytes(raw, host):
    prefix = "标题 ".encode()
    body = prefix + raw + b"/post\n"
    row, = observations(body)
    assert row["hostname"] == host and row["byte_offset"] == len(prefix)
    assert row["raw_token"].encode() == raw and row["repair"] == v3.RULE
    assert "literal_url" not in row and v3.clean(row["raw_token"]) == host
    assert list(ocr.repairs(body, {"source_file": "scan", "year": 1999}, LABELS)) == [row]


@pytest.mark.parametrize("raw", [
    b"http://" + b"a . " * 126 + b"com", b"http://" + b"a" * 64 + b" . example.org",
    b"http://a . example.com . " + b"e" * 64 + b".org",
    b"http://a . example.com . invalid", b"http://a . example.org_bad",
    b"http://a . example.org@evil.com", b"www . com", b"www . -invalid . org",
    b"www . exam ple . org", b"www . x . invalid", b"ftp://www . example . org",
    b"http://example . com . .org", b"www . user.org:password@test.com",
    b"http://a . b.org..malformed.net",
])
def test_invalid_tokens_never_fall_back_to_a_shorter_host(raw):
    assert observations(raw) == []


def test_incomplete_fragments_never_displace_an_independent_literal():
    body = b"http://example.com . org/first\nhttp://example.com/real\n"
    literal, repaired = observations(body)
    assert literal["hostname"] == "example.com" and literal["literal_url"] == "http://example.com/real"
    assert literal["byte_offset"] == body.index(b"http:", 1)
    assert repaired["hostname"] == "example.com.org" and "literal_url" not in repaired
    clean, = observations(b"https://www.example.org. Next item follows")
    assert clean["hostname"] == "www.example.org" and "repair" not in clean
    first, second = observations(b"http://example.com . http://another.org")
    assert first["literal_url"] == "http://example.com" and second["literal_url"] == "http://another.org"


def test_synthetic_deep_host_corpus_keeps_exact_authorities_and_unassigned_years():
    n = 9529
    dirty = b"".join(f"http://a{i} . b . c . d . e . f . g . h . i . com . org/x\n".encode()
                     for i in range(n))
    expected = {f"a{i}.b.c.d.e.f.g.h.i.com.org" for i in range(n)}
    meta = {"year": 1999, "field_date": "1999-01-01", "source_file": "offline_djvu.txt"}
    for body in (dirty, dirty.replace(b" . ", b".")):
        found = set()
        for _, value in ocr.observations(v3.Packet((body, meta, 0, LABELS))):
            row = value["ocr"]
            assert body.startswith(row["raw_token"].encode(), row["byte_offset"])
            assert value["observed_year"] is None and not value["year_evidence_for_target"]
            assert value["hostname"] not in found
            found.add(value["hostname"])
        assert found == expected


def submit_version(fleet, hit, monkeypatch, pin):
    previous = native.version
    with monkeypatch.context() as ctx:
        ctx.setattr(native, "version", lambda fmt: pin if fmt == "periodical" else previous(fmt))
        task, = fleet.submit(hit)["created"]
    return task


@pytest.mark.parametrize("pin,expected", [(native.EDITION_V1, "periodical"), (native.EDITION_V2, "periodical-v2"),
                                          (native.version("periodical"), "periodical-v3")])
def test_three_versions_keep_their_original_proof_and_match_semantics(tmp_path, monkeypatch, pin, expected):
    body = DEEP + b"/post\n" + b" " * 2100
    fleet = Documents(tmp_path)
    hit, raw = edition(tmp_path, body)
    original = submit_version(fleet, hit, monkeypatch, pin)
    assert fleet.collect(raw, body)["state"] == "complete"
    entry, = fleet.pending()
    assert native.adapter(entry["task"]) == expected
    assert native.versions(["periodical"])[expected] == pin
    row, = unpack(fleet)
    value = row["record"]
    assert value["hostname"] == ("a.b.c.d.e.f.g.h.i.com.org" if expected == "periodical-v3"
                                 else "a.b.c.d.e.f.g.h.i.com")
    assert value["observed_year"] is None and value["year_evidence_for_target"] is False
    assert value["original_url"] is None
    assert fleet.submit(hit)["existing"] == [original]
    assert edition_upgrade.migrate_v3(fleet.central, apply=True)["eligible"] == 0


@pytest.mark.parametrize("attempted", [False, True])
def test_v3_upgrade_never_repeats_a_paid_attempt(tmp_path, monkeypatch, attempted):
    fleet = Documents(tmp_path)
    hit, raw = edition(tmp_path, DEEP)
    old = submit_version(fleet, hit, monkeypatch, native.EDITION_V2)
    if attempted:
        assert fleet.collect(raw, DEEP[::-1])["reason"] == "periodical_ocr_checksum_mismatch"
    before = edition_upgrade.migrate_v3(fleet.central)
    assert before["eligible"] == int(not attempted) and before["replaced"] == 0
    assert edition_upgrade.migrate_v3(fleet.central, apply=True)["replaced"] == int(not attempted)
    assert edition_upgrade.migrate_v3(fleet.central)["eligible"] == 0
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == int(attempted)
        if not attempted:
            assert tuple(db.execute("SELECT old.task_id,t.parser_version FROM edition_replacements r "
                                    "JOIN tasks old ON old.task_id=r.original JOIN tasks t ON t.task_id=r.replacement"
                                    ).fetchone()) == (old, native.version("periodical"))


@pytest.mark.parametrize("padding,stamp", [(0, None), (2100, None), (2100, "June 1, 1999"), (2100, "1-Jun-1999")])
def test_reference_replay_accounts_for_displaced_fragments_and_spans(tmp_path, padding, stamp):
    raw = b"http://example.com . org/post\nhttp://example.com/real\n" + DEEP + b"\n" + b" " * padding
    task, md = edition(tmp_path, raw, date=stamp)
    task.update(metadata=ref(md), input=ref(raw))
    metadata, original = tmp_path / "metadata", tmp_path / "original"
    metadata.write_bytes(md)
    original.write_bytes(raw)
    options = {"source": task, "provider": "fixture", "contract": "fixture", "output_max_bytes": MIB,
               "transport": "retained"}
    result = replay.compare(tmp_path / "comparison", config(tmp_path), options, original,
                            metadata=metadata, periodical_pages=tmp_path / "pages")
    assert result["excluded_fragments"] == result["independent_literals"] == 1
    assert result["repaired_references"] == 2 and result["production_contribution"] == "0"
    assert ("selection" in result) == (not padding or stamp is not None)
