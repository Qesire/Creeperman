"""Capture discovery retains response classes without inventing eligibility."""
from contextlib import closing
import base64
import hashlib
import json
import re

import pytest

from creeperman import source_capture_evidence
from creeperman.cdx import FIELDS, LEGACY_QUERY_SCOPE, QUERY_SCOPE
from creeperman.core import bit, canonical
from creeperman.online import lookup_result, replay_result, request_spec
from creeperman.source_capture_evidence import _replay_disposition, _suggest, _verified_index_candidate, export
from creeperman.source_settlement import Coordinator
from creeperman.store import Store

from test_source_capture_evidence import CAPTURE, URL, lane, pending_result
from test_source_settlement import configured  # noqa: F401


OK = {"state": "received", "requests": 1, "http_status": 200, "truncated": False}
TARGET = {"hostname": "new.com", "target_mask": bit(1996)}


def capture(status="200", mime="text/html", stamp=CAPTURE, url=URL):
    return [stamp, url, status, mime, "A" * 32, "512"]


class IndexCapture:
    def __init__(self, rows):
        self.rows, self.calls = rows, []

    def fetch(self, endpoint, params):
        self.calls.append((endpoint, params))
        assert "cdx" in endpoint, "metadata candidates must not require another body fetch"
        return OK, canonical([FIELDS, *self.rows])


@pytest.mark.parametrize("provider", ["ia", "arquivo"])
def test_lookup_keeps_all_response_classes_without_changing_the_original_fields(provider):
    rows = [capture("301"), capture("302"), capture("401"), capture("403"),
            capture("500"), capture("200", "text/plain"), capture("200", "application/pdf"),
            capture("-", "warc/revisit"), capture()]
    outside = [capture(url="http://www.new.com/page"), capture(stamp="19970101000000")]
    body = (canonical([FIELDS, *rows, *outside]) if provider == "ia" else b"".join(
        canonical({"timestamp": row[0], "url": row[1], "status": row[2], "mime": row[3],
                   "digest": row[4], "length": row[5]}) for row in rows + outside))
    result = lookup_result(provider, TARGET, body, OK)
    observed = [(row["statuscode"], row["mimetype"]) for row in result["potential_witnesses"]]
    assert observed == [(row[2], row[3]) for row in rows]
    assert result["state"] == "potential_witness" and result["witness_mask"] == bit(1996)
    assert result["qualification"] == "not_evaluated" and result["query_scope_complete"] is False
    legacy = lookup_result(provider, TARGET, body, OK, query_scope=LEGACY_QUERY_SCOPE)
    assert [(row["statuscode"], row["mimetype"]) for row in legacy["potential_witnesses"]] == [("200", "text/html")]


def test_arquivo_translates_exact_host_and_sparse_year_filters_without_quality_predicates():
    target = {**TARGET, "target_mask": bit(1996) | bit(2001), "same_host": True}
    _, params = request_spec("arquivo", "lookup", target, query_scope=QUERY_SCOPE)
    filters = dict(value[1:].split(":", 1) for value in params["filter"])
    assert set(filters) == {"url", "timestamp"}
    assert re.match(filters["url"], "HTTP://new.com.:8080/archive/page")
    assert not re.match(filters["url"], "http://www.new.com/page")
    assert re.match(filters["timestamp"], "20010101000000")
    assert not re.match(filters["timestamp"], "19990101000000")
    _, legacy = request_spec("arquivo", "lookup", target, query_scope=LEGACY_QUERY_SCOPE)
    assert legacy["filter"] == ["status:200", "mime:text/html"]


@pytest.mark.parametrize("fields,missing", [
    ({"mime": "warc/revisit"}, ["status"]),
    ({"status": "200"}, ["mime"]),
    ({}, ["status", "mime"]),
])
def test_minimal_arquivo_rows_do_not_discard_other_captures(fields, missing):
    first = {"timestamp": CAPTURE, "url": URL, **fields}
    second = {"timestamp": CAPTURE, "url": URL + "?page=2", "status": "200", "mime": "text/html"}
    result = lookup_result("arquivo", TARGET, canonical(first) + canonical(second), OK)
    assert result["state"] == "potential_witness" and len(result["potential_witnesses"]) == 2
    witness = result["potential_witnesses"][0]
    assert witness["missing_index_fields"] == missing
    assert witness["statuscode"] == fields.get("status", "-")
    assert witness["mimetype"] == fields.get("mime", "-")
    assert result["qualification"] == "not_evaluated"
    assert lookup_result("arquivo", TARGET, canonical(first), OK, query_scope=LEGACY_QUERY_SCOPE)["state"] == "invalid_response"


@pytest.mark.parametrize("status,mime", [("301", "text/html"), ("403", "text/html"),
                                         ("200", "application/pdf"), ("-", "warc/revisit")])
def test_retained_alternate_response_enters_review_without_an_automatic_award(configured, tmp_path, status, mime):
    config, pointer, prior = configured
    unchanged = pointer.read_bytes(), prior.read_bytes()
    collector = IndexCapture([capture(status, mime)])
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, collector)) as evidence:
        pending_result(coordinator, ["new.com"])
        assert evidence.tick()["screen"]["enqueued"] == 1
        assert evidence.tick()["targets"] == {"index_ready_for_review": 1}
        out = tmp_path / "pending.jsonl"
        assert export(evidence.state, out)["dispositions"] == {"index_ready_for_review": 1}
        row = json.loads(out.read_bytes())
        assert (row["capture_status"], row["capture_mimetype"]) == (status, mime)
        assert (row["index_record"]["statuscode"], row["index_record"]["mimetype"]) == (status, mime)
        assert row["validation_status"] == "pending_review"
        assert evidence.store.get_local_bytes(row["source_ref"], limit=4096) == canonical([FIELDS, capture(status, mime)])
        review = coordinator.tick_capture_reviews(evidence.state)
        assert review["reviewed"] == 0 and review["skipped_not_deterministic"] == 1
        assert not review["errors"] and not review["receipts"]
        assert (pointer.read_bytes(), prior.read_bytes()) == unchanged
        assert len(collector.calls) == 1


def test_candidate_selection_keeps_auto_profile_available_without_dropping_other_records(configured, tmp_path):
    config, _, _ = configured
    rows = [capture("301"), capture("200", "application/pdf"), capture()]
    collector = IndexCapture(rows)
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, collector)) as evidence:
        pending_result(coordinator, ["new.com"])
        evidence.tick()
        assert evidence.tick()["targets"] == {"index_ready_for_review": 1}
        saved = json.loads(evidence.db.execute("SELECT evidence FROM targets").fetchone()[0])
        assert (saved["capture_status"], saved["capture_mimetype"]) == ("200", "text/html")
        receipt = json.loads(evidence.db.execute("SELECT receipt FROM attempts").fetchone()[0])
        assert len(receipt["potential_witnesses"]) == len(rows)
        assert coordinator.tick_capture_reviews(evidence.state)["reviewed"] == 1


def test_sibling_year_reuses_non_html_index_without_fabricating_200_html(configured, tmp_path):
    config, _, _ = configured
    rows = [capture("301", "text/plain"), capture("403", "text/plain", stamp="19970101000000")]
    collector = IndexCapture(rows)
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, collector)) as evidence:
        pending_result(coordinator, ["new.com"], years=(1996, 1997))
        assert evidence.tick()["screen"]["enqueued"] == 2
        evidence.tick()
        assert evidence.tick()["probe"]["state"] == "local_index_match"
        saved = [json.loads(row[0]) for row in evidence.db.execute("SELECT evidence FROM targets ORDER BY year")]
        assert [(row["capture_status"], row["capture_mimetype"]) for row in saved] == [
            ("301", "text/plain"), ("403", "text/plain")]
        assert saved[0]["source_ref"] == saved[1]["source_ref"]
        assert len(collector.calls) == 1
        assert coordinator.tick_capture_reviews(evidence.state)["reviewed"] == 0


@pytest.mark.parametrize("hostname,path,member", [
    ("same.org.same.org", "/", "/catalog/entry.html"),
    ("new.com", "/history.pdf", "/software/manual.html"),
    ("new.com", "/image.JPG", "/ads/banner.html"),
    ("new.com", "/download.zip", "/drivers/README.html"),
])
def test_observed_navigation_links_survive_filename_and_member_directory_hints(hostname, path, member):
    url = "http://" + hostname + path
    record = {"kind": "html_reference", "reference_role": "navigation", "tag": "a",
              "observed_year": None, "hostname": hostname, "original_url": url,
              "year_evidence_for_target": False, "locator": "fixture:member:1",
              "media_member": {"member_path": member, "iso_recording_date": {"recorded_year": 1999}}}
    result = _suggest({"record_type": "observation", "record": record}, (), {"com", "org"})
    assert result == ((1999,), hostname, url)
    assert record["observed_year"] is None and record["year_evidence_for_target"] is False
    # An embedded asset is not promoted into a website navigation observation.
    assert _suggest({"record_type": "observation", "record": {**record, "tag": "img", "reference_role": "embedded"}},
                    (), {"com", "org"}) is None


def test_old_arquivo_integer_200_projection_keeps_its_retained_positive_witness(tmp_path):
    store = Store(str(tmp_path / "store"))
    body = b"<title>Historical website</title><body>Original page.</body>"
    digest = base64.b32encode(hashlib.sha1(body).digest()).decode()
    raw = canonical({"timestamp": CAPTURE, "url": URL, "status": 200, "mime": "text/html",
                     "digest": digest, "filename": "original.warc.gz", "length": str(len(body))})
    source = store.put_bytes(raw)
    legacy, = lookup_result("arquivo", TARGET, raw, OK, query_scope=LEGACY_QUERY_SCOPE)["potential_witnesses"]
    current, = lookup_result("arquivo", TARGET, raw, OK)["potential_witnesses"]
    assert legacy["statuscode"] == "200" and current["statuscode"] == 200
    record = {"provider": "arquivo", "hostname": "new.com", "year": 1996,
              "source_ref": source, "source_sha256": source["sha256"], "index_record": legacy,
              "original_url": URL, "timestamp": CAPTURE}
    assert _verified_index_candidate(record, store)
    assert not _verified_index_candidate({**record, "index_record": {**legacy, "statuscode": "302"}}, store)
    request = {**legacy, "hostname": "new.com"}
    replay = replay_result("arquivo", request, body, {**OK, "headers": {
        "memento-datetime": "Mon, 01 Jan 1996 00:00:00 GMT", "link": f'<{URL}>; rel="original"',
        "content-type": "text/html"}})
    record.update(replay=replay, replay_ref=store.put_bytes(body))
    assert _replay_disposition(record, store) == ("ready_for_review", None)
    assert store.get_local_bytes(source, limit=4096) == raw
    assert record["index_record"]["statuscode"] == "200"


def test_l1_skips_migration_before_reusing_the_retained_sibling_warc(configured, tmp_path, monkeypatch):
    config, _, _ = configured
    migration = "AWP-Roteiro-20090510220431-00003.arc.gz"
    rows = [
        {"timestamp": CAPTURE, "url": URL, "status": "403", "mime": "text/plain",
         "digest": "A" * 32, "filename": "first.warc.gz"},
        {"timestamp": "19970101000000", "url": URL, "status": "200", "mime": "text/html",
         "digest": "A" * 32, "filename": migration},
        {"timestamp": "19970201000000", "url": URL, "status": "200", "mime": "text/html",
         "digest": "A" * 32, "filename": "sibling.warc.gz"},
    ]
    raw = b"".join(canonical(row) for row in rows)
    calls, checked = [], []

    class Arquivo:
        def fetch(self, endpoint, params):
            calls.append((endpoint, params))
            assert endpoint == "https://arquivo.pt/wayback/cdx"
            return OK, raw

    verify = source_capture_evidence._verified_index_candidate

    def track_verification(record, store):
        result = verify(record, store)
        checked.append((record["year"], record["index_record"].get("filename"), result))
        return result

    monkeypatch.setattr(source_capture_evidence, "LOOKUPS", (("arquivo", False), ("arquivo", True)))
    monkeypatch.setattr(source_capture_evidence, "_verified_index_candidate", track_verification)
    with closing(Coordinator(config)) as coordinator, closing(lane(tmp_path, config, Arquivo())) as evidence:
        pending_result(coordinator, ["new.com"], years=(1996, 1997))
        assert evidence.tick()["screen"]["enqueued"] == 2
        evidence.tick()
        result = evidence.tick()
        assert result["probe"] == {"state": "local_index_match", "requests": 0}
        assert len(calls) == 1
        assert (1997, migration, False) in checked
        assert (1997, "sibling.warc.gz", True) in checked

        saved = [json.loads(row[0]) for row in evidence.db.execute("SELECT evidence FROM targets ORDER BY year")]
        assert [(row["year"], row["capture_status"], row["capture_mimetype"], row["timestamp"])
                for row in saved] == [
            (1996, "403", "text/plain", CAPTURE), (1997, "200", "text/html", "19970201000000")]
        assert [row["index_record"]["filename"] for row in saved] == ["first.warc.gz", "sibling.warc.gz"]
        assert saved[0]["source_ref"] == saved[1]["source_ref"]
        assert evidence.store.get_local_bytes(saved[1]["source_ref"], limit=4096) == raw
        assert all(row["validation_status"] == "pending_review" for row in saved)
        assert evidence.db.execute("SELECT count(*) FROM local_index WHERE filename=?", (migration,)).fetchone()[0] == 1

        migration_candidate = {**saved[1], "timestamp": rows[1]["timestamp"],
            "index_record": {**saved[1]["index_record"], "timestamp": rows[1]["timestamp"], "filename": migration}}
        assert not verify(migration_candidate, evidence.store)
        assert migration_candidate["date_semantics"] == "converted_arc_local_file_mtime"
        assert coordinator._auto_capture_decision(migration_candidate, "synthetic-test") is None
        reviewed = coordinator.tick_capture_reviews(evidence.state)
        assert reviewed["reviewed"] == 1 and reviewed["skipped_not_deterministic"] == 1
        assert not reviewed["errors"] and len(calls) == 1
