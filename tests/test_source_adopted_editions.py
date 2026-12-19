"""Repository-adjudicated source editions join review without new acquisitions."""
from contextlib import closing
from copy import deepcopy
import hashlib
from importlib.resources import files
import json
from pathlib import Path
import struct
import time

import pytest

from creeperman import source_review, source_review_status, source_worker
from creeperman.core import canonical
from creeperman.source_hub import open_server
from creeperman.source_queue import SourceQueue
from test_source_media import iso_file
from test_source_pdf import review_pdf
from test_source_review import fixture_config, parsed, review
from test_source_worker_pipeline import TOKEN, args, descriptor, retained_db, serving
from test_source_installshield import archive_bytes
from test_source_help import make_help


@pytest.fixture(autouse=True)
def isolated_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def test_bundled_luckman_spec_is_exact_and_only_default_in_recorded_policy(tmp_path):
    bundled = json.loads(files("creeperman").joinpath("source_review_specs", "luckman_v1_2_1996.json").read_text())
    repository = json.loads((Path(__file__).parents[1] / "config/source_review_specs/luckman_v1_2_1996.json").read_text())
    assert bundled == repository
    adopted = source_review.adopted_review_rules({})
    rule = next(rule for rule in adopted if rule["adopted_specification"] == "luckman_v1_2_1996.json")
    assert rule["edition_binding"] == {"source_url": "https://archive.org/download/LOIWWWYP/LOIWWWYP.iso",
        "bytes": 628613120, "checksums": {"sha1": "23150c858225700e5df7ec28de5a7ac6f20f187f"}}
    assert rule["member_prefix"] == "/CATALOG/PUBFILES/" and rule["entry_format"] == "pdf_review_first_page"
    assert source_review.adopted_review_rules({"data_kind": "synthetic_fixture"}) == []
    assert source_review.adopted_review_rules({"source_review": {"adopted_editions": False}}) == []
    # This is a descriptor-only fixture, never a claim to possess this ISO.
    task = {"source_id": "fixture", "origin_family": "fixture", "format": "iso9660",
            "source_url": rule["edition_binding"]["source_url"], "checksums": rule["edition_binding"]["checksums"],
            "input": {"sha256": "a" * 64, "bytes": 628613120}}
    assert source_review._bound_rule(task, rule)
    prepared = source_review._prepared_rule(task, rule)
    assert prepared["input_sha256"] == prepared["edition_sha256"] == task["input"]["sha256"]
    for changes in ({"source_url": "https://archive.org/download/other/LOIWWWYP.iso"},
                    {"checksums": {"sha1": "0" * 40}}, {"checksums": {}},
                    {"input": {"sha256": "a" * 64, "bytes": 628613119}}, {"format": "pdf"}):
        assert not source_review._bound_rule({**task, **changes}, rule)
    with closing(source_review.ReviewContext({}, tmp_path, tmp_path / "context")) as context:
        assert [r["id"] for r in context.rules] == [rule["id"] for rule in adopted]
        status = source_review_status.diagnose({"job": "descriptor-only-fixture", "task": task,
            "parser": {"input": task["input"]}, "review": {"review_policy": context.policy}}, config={})
        assert status["current_rules"]["matching_rule_ids"] == [rule["id"]]
        assert status["current_rules"]["rules_or_version_changed"] is False


def test_new_riders_html_scope_binds_only_the_reviewed_edition_and_body_members():
    name = "new_riders_summer_fall_1996.json"
    bundled = json.loads(files("creeperman").joinpath("source_review_specs", name).read_text())
    repository = json.loads((Path(__file__).parents[1] / "config/source_review_specs" / name).read_text())
    assert bundled == repository
    rule = next(r for r in source_review.adopted_review_rules({}) if r["adopted_specification"] == name)
    assert len(rule["member_paths"]) == 39
    assert rule["entry_format"] == "html_navigation"
    task = {"source_id": "descriptor-only-fixture", "origin_family": "fixture", "format": "iso9660",
        "source_url": bundled["source_url"], "checksums": bundled["checksums"],
        "input": {"sha256": "b" * 64, "bytes": bundled["source_bytes"]}}
    prepared = source_review._prepared_rule(task, rule)
    year, paths = prepared.media_scope
    assert year == 1996 and "/WWWYP/ANIMALS.HTM;1" in paths and "/WWWYP/APPCPT8.HTM;1" in paths
    for path in ("/WWWYP/WELCOME.HTM;1", "/WWWYP/HTTOC.HTM;1", "/WWWYP/HTINDEX.HTM;1", "/README.TXT;1"):
        assert path not in paths
    for changes in ({"checksums": {"sha1": "0" * 40}},
                    {"source_url": "https://archive.org/download/WWWYP/WWWYP.iso"},
                    {"input": {"sha256": "b" * 64, "bytes": bundled["source_bytes"] + 2048}}):
        assert not source_review._bound_rule({**task, **changes}, rule)


def test_new_riders_style_body_rule_reviews_retained_html_without_admitting_promotional_pages(tmp_path):
    image = iso_file(tmp_path, [("/WWWYP/ANIMALS.HTM;1", b'<h3>Website entry</h3><a href="http://www.new.com/">Entry</a>'),
        ("/WWWYP/WELCOME.HTM;1", b'<a href="http://www.publisher.com/">Publisher promotion</a>')])
    raw, url = image.read_bytes(), "https://fixture.example.org/edition.iso"
    accepted = next(r for r in source_review.adopted_review_rules({})
                    if r["adopted_specification"] == "new_riders_summer_fall_1996.json")
    accepted = {**accepted, "id": "synthetic-html-edition", "adopted_specification": "synthetic-test-only",
        "edition_binding": {"source_url": url, "bytes": len(raw), "checksums": {"sha1": hashlib.sha1(raw).hexdigest()}}}
    parts = parsed(tmp_path / "parsed", raw, "iso9660", source_url=url, checksums=accepted["edition_binding"]["checksums"])
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [accepted]
    manifest, rows = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == 1
    qualified = [row for row in rows if row["record_type"] == "host_year"]
    assert {row["hostname"] for row in qualified} == {"www.new.com"}
    gaps = [row for row in rows if row["record_type"] == "evidence_gap"]
    assert {row["hostname"] for row in gaps} == {"www.publisher.com"}
    assert all(row["year"] is None and row["review_status"] == "pending" and not row.get("decision") for row in gaps)
    assert rows[0]["year"] == 1996


def test_harley_edition_is_bound_to_exact_named_book_and_only_typed_entry_controls(tmp_path):
    name = "harley_hahn_1997_harlnet.json"
    bundled = json.loads(files("creeperman").joinpath("source_review_specs", name).read_text())
    repository = json.loads((Path(__file__).parents[1] / "config/source_review_specs" / name).read_text())
    assert bundled == repository and bundled["edition_year"] == 1997
    assert bundled["installshield_members"][0]["member_path"] == "DOCUMENT/HARLNET.MVB"
    # Synthetic books exercise the same selection; no fixture impersonates the
    # historical original's checksum or claims to supply production evidence.
    def book(hostname):
        payload = b"\0" * 6 + b"VRX1, URL, `2:7,http://" + hostname.encode() + b"/\0"
        embedded = b"\x86\x05" + struct.pack("<H", (len(payload) + 16384) << 1) + payload
        return make_help(text=b"http://www.explanatory.org/\0\0\0",
                         format_commands=b"\x82" + embedded + b"\xff", mediaview_sparse=True)
    primary, other = book("www.new.com"), book("www.other.com")
    archive = archive_bytes([("HARLNET.MVB", primary), ("WBMP1.MVB", other)])
    image = iso_file(tmp_path, [("/DATA.Z;1", archive), ("/SUPPORT.HLP;1", book("www.support.com"))])
    raw, url = image.read_bytes(), "https://synthetic.example.org/fixture.iso"
    accepted = next(r for r in source_review.adopted_review_rules({}) if r["adopted_specification"] == name)
    accepted = {**accepted, "id": "synthetic-typed-directory", "adopted_specification": "synthetic-test-only",
        "installshield_members": [{"member_path": "DOCUMENT/HARLNET.MVB", "member_bytes": len(primary),
                                    "decoded_sha256": hashlib.sha256(primary).hexdigest()}],
        "edition_binding": {"source_url": url, "bytes": len(raw), "checksums": {"sha1": hashlib.sha1(raw).hexdigest()}}}
    parts = parsed(tmp_path / "parsed", raw, "iso9660", source_url=url, checksums=accepted["edition_binding"]["checksums"])
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [accepted]
    manifest, rows = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == 1
    qualified = [row for row in rows if row["record_type"] == "host_year"]
    assert {(row["hostname"], row["year"]) for row in qualified} == {("www.new.com", 1997)}
    gaps = [row for row in rows if row["record_type"] == "evidence_gap"]
    assert {row["hostname"] for row in gaps} == {"www.explanatory.org", "www.other.com", "www.support.com"}
    assert all(row["year"] is None and row["review_status"] == "pending" and not row.get("decision") for row in gaps)


def fixture_rule(raw, url):
    return {"id": "synthetic-adopted-edition", "profile": "dated_media_directory", "reviewer": "synthetic fixture",
        "reason": "Explicit synthetic reviewed edition; never production evidence", "edition_year": 1996,
        "date_locator": "synthetic edition statement", "year_semantics": "synthetic first-page directory entries",
        "date_semantics": "reviewed_media_directory_edition", "iso_namespace": "iso_path",
        "entry_format": "pdf_review_first_page", "reviewed_all_selected_entries": True,
        "member_prefix": "/CATALOG/PUBFILES/", "adopted_specification": "synthetic-test-only",
        "edition_binding": {"source_url": url, "bytes": len(raw), "checksums": {"sha1": hashlib.sha1(raw).hexdigest()}}}


def image_bytes(tmp_path):
    image = iso_file(tmp_path, [("/CATALOG/PUBFILES/A.PDF;1", review_pdf(printed="www.new.com", uri="http://www.new.com", pages=2)),
        ("/HELP.HTM;1", b'<a href="http://www.support.com/">Support</a>')])
    return image.read_bytes()


def test_edition_scope_does_not_date_help_second_pages_or_missing_baseline(tmp_path):
    raw = image_bytes(tmp_path)
    url = "https://edition.example.org/reviewed.iso"
    accepted = fixture_rule(raw, url)
    parts = parsed(tmp_path / "parsed", raw, "iso9660", source_url=url,
                   checksums=accepted["edition_binding"]["checksums"])
    config = fixture_config(tmp_path)
    config.pop("baseline")
    config.pop("reviewed_pointer")
    config["source_review"]["rules"] = [accepted]
    before = parts[2].read_bytes()
    manifest, rows = review(parts, config)
    assert manifest["stats"]["source_reviewable_keys"] == 1
    assert manifest["stats"]["undated_records"] >= 2
    assert rows[0]["hostname"] == "www.new.com" and rows[0]["year"] == 1996
    assert rows[0]["membership"] == {"baseline": None, "reviewed": None}
    assert manifest["local_settlement"] is None and manifest["qualified_new_eed"] is None
    assert parts[2].read_bytes() == before
    prepared = source_review._prepared_rule(parts[0], accepted)
    for invalid in ("/HELP.HTM;1", "/CATALOG/PUBFILES_OTHER/A.PDF;1", "/CATALOG/PUBFILES/../HELP.PDF;1"):
        assert invalid not in prepared.media_scope[1]


def test_normal_worker_restart_adopts_only_matching_retained_edition_without_raw_get(tmp_path, monkeypatch):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = image_bytes(tmp_path)
    unrelated = b'<a href="http://www.unrelated.com/">Unreviewed directory reference</a>'
    url = "https://edition.example.org/reviewed.iso"
    accepted = fixture_rule(raw, url)
    config = fixture_config(tmp_path)
    config.pop("baseline")
    config.pop("reviewed_pointer")
    configured = tmp_path / "node.json"
    configured.write_bytes(canonical(config))
    database, hub_state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw, unrelated])
    task = descriptor(raw, url=url, fmt="iso9660")
    task["checksums"] = accepted["edition_binding"]["checksums"]
    calls = []
    original = source_worker.Hub.original
    def original_get(client, *args, **kwargs):
        calls.append(args)
        return original(client, *args, **kwargs)
    monkeypatch.setattr(source_worker.Hub, "original", original_get)
    with closing(SourceQueue(hub_state, database)) as queue:
        matching, _ = queue.enqueue(task)
        other, _ = queue.enqueue(descriptor(unrelated, fmt="html", url="https://other.example.org/directory"))
    with serving(open_server(database, hub_state, TOKEN, port=0,
                             original_roots=[tmp_path / "worker" / "objects"])) as server:
        options = args(tmp_path, server, slots=1, download_slots=1, upload_slots=1, review_config=configured)
        first = source_worker.work(options)
        assert first["committed"] == 2
        raw_gets = len(calls)
        jobs = {json.loads(p.read_bytes())["id"]: p for p in (options.state / "jobs").glob("*/job.json")}
        before = {job: path.read_bytes() for job, path in jobs.items()}
        completed = json.loads(jobs[matching].read_bytes())
        parser_path = Path(completed["outbox"]["result_path"])
        parser_before = parser_path.read_bytes()
        assert not Path(completed["outbox"]["body"]["raw_cache"]["path"]).exists()
        # An explicit synthetic rule follows the same configured-rule path;
        # the only production default remains the adjudicated Luckman edition.
        config["source_review"]["rules"] = [accepted]
        configured.write_bytes(canonical(config))
        second = source_worker.work(options)
        update = second["adopted_edition_review"]
        assert update["selected_jobs"] == [matching]
        assert update["reviewed"] == update["committed"] == 1 and update["blocked"] == 0
        assert second["claimed"] == second["downloaded"] == second["parsed"] == 0
        assert len(calls) == raw_gets and parser_path.read_bytes() == parser_before
        assert all(path.read_bytes() == before[job] for job, path in jobs.items())
        again = source_worker.work(options)
        assert again["adopted_edition_review"]["skipped"] == 1
        assert again["adopted_edition_review"]["reviewed"] == 0
    with closing(SourceQueue(hub_state, database)) as queue:
        current = json.loads(queue.db.execute("SELECT manifest FROM source_reviews WHERE job=?", (matching,)).fetchone()[0])
        assert current["stats"]["source_reviewable_keys"] == 1
        assert current["baseline_snapshot"] is None and current["reviewed_snapshot"] is None
        assert current["local_settlement"] is None and current["qualified_new_eed"] is None
        assert queue.db.execute("SELECT count(*) FROM source_review_versions WHERE job=?", (matching,)).fetchone()[0] == 2
        assert queue.db.execute("SELECT count(*) FROM source_review_versions WHERE job=?", (other,)).fetchone()[0] == 1
        assert queue.db.execute("SELECT count(*) FROM source_acquisitions").fetchone()[0] == 2


@pytest.mark.parametrize("old_pending", [False, True])
def test_normal_worker_recovers_unavailable_review_hub_in_same_run_without_reparse(tmp_path, monkeypatch, old_pending):
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    raw = image_bytes(tmp_path)
    url = "https://edition.example.org/reviewed.iso"
    accepted = fixture_rule(raw, url)
    config = fixture_config(tmp_path)
    config.pop("baseline")
    config.pop("reviewed_pointer")
    configured = tmp_path / "node.json"
    configured.write_bytes(canonical(config))
    database, hub_state = tmp_path / "originals.sqlite", tmp_path / "hub"
    retained_db(database, [raw])
    task = descriptor(raw, url=url, fmt="iso9660")
    task["checksums"] = accepted["edition_binding"]["checksums"]
    with closing(SourceQueue(hub_state, database)) as queue:
        queue.enqueue(task)
    with serving(open_server(database, hub_state, TOKEN, port=0,
                             original_roots=[tmp_path / "worker" / "objects"])) as server:
        options = args(tmp_path, server, slots=1, download_slots=1, upload_slots=1, review_config=configured)
        assert source_worker.work(options)["committed"] == 1
        job_path, = (options.state / "jobs").glob("*/job.json")
        original_job = job_path.read_bytes()
        job = json.loads(original_job)
        parser_path = Path(job["outbox"]["result_path"])
        original_parser = parser_path.read_bytes()
        assert not Path(job["outbox"]["body"]["raw_cache"]["path"]).exists()
        config["source_review"]["rules"] = [accepted]
        configured.write_bytes(canonical(config))

        def no_original(*args, **kwargs):
            raise AssertionError("review recovery must never acquire an original")
        monkeypatch.setattr(source_worker.Hub, "original", no_original)
        monkeypatch.setattr(source_worker, "_source_connection", no_original)
        submitted = []
        class CountingExecutor(source_worker.ProcessPoolExecutor):
            def submit(self, function, *args, **kwargs):
                # Linux startup probes import parsers without processing a job.
                if function is not source_worker._parser_probe:
                    submitted.append(function.__name__)
                return super().submit(function, *args, **kwargs)
        monkeypatch.setattr(source_worker, "ProcessPoolExecutor", CountingExecutor)

        failures, review_requests, claims, bodies = [], [], [], []
        original_post = server.RequestHandlerClass.do_POST
        def temporarily_unavailable(handler):
            if handler.path == "/v1/review":
                review_requests.append(time.monotonic())
                if not failures:
                    handler.rfile.read(int(handler.headers["Content-Length"]))
                    failures.append(True)
                    handler._send(503, {"error": "synthetic startup unavailable"}, headers={"Retry-After": "1"})
                    return
            return original_post(handler)
        monkeypatch.setattr(server.RequestHandlerClass, "do_POST", temporarily_unavailable)
        original_call = source_worker.Hub.call
        def observe_calls(client, route, body):
            if route == "claim":
                claims.append(time.monotonic())
            elif route == "review":
                bodies.append(canonical(body))
            return original_call(client, route, body)
        monkeypatch.setattr(source_worker.Hub, "call", observe_calls)

        if old_pending:
            config["source_review"]["rules"] = [{**accepted, "id": "synthetic-prior-review",
                "reason": "Earlier explicitly synthetic review policy"}]
            configured.write_bytes(canonical(config))
            previous = source_worker.rereview(options)
            assert previous["reviewed"] == previous["pending"] == 1
            config["source_review"]["rules"] = [accepted]
            configured.write_bytes(canonical(config))
        resumed = source_worker.work(options)
        adopted = resumed["adopted_edition_review"]
        assert adopted["reviewed"] == 1 and adopted["committed"] == 1 + int(old_pending)
        assert adopted["pending"] == 0 and adopted["pending_updates"] == []
        assert adopted["state"] == "completed"
        assert resumed["claimed"] == resumed["downloaded"] == resumed["parsed"] == resumed["committed"] == 0
        assert submitted == ["_rereview_job"] * (1 + int(old_pending))
        assert len(review_requests) == 2 + int(old_pending) and review_requests[1] - review_requests[0] >= .95
        if not old_pending:
            assert any(review_requests[0] < at < review_requests[1] for at in claims)
        assert bodies[0] == bodies[1]
        updates = sorted((json.loads(path.read_bytes()) for path in job_path.parent.glob("reviews/*/review-update.json")),
                         key=lambda update: update["created_at"])
        assert len(updates) == 1 + int(old_pending)
        assert all(update["acknowledged"] and update["response"]["status"] == "committed" for update in updates)
        assert updates[0]["delivery_retry"]["attempts"] == 1
        assert updates[0]["delivery_retry"]["server_not_before"] > 0
        assert canonical(updates[0]["body"]) == bodies[0]
        assert updates[-1]["body"]["review"]["review_policy"]["rules"] == [accepted]
        if old_pending:
            assert canonical(updates[1]["body"]) == bodies[2] and bodies[2] != bodies[0]
        assert job_path.read_bytes() == original_job and parser_path.read_bytes() == original_parser
        again = source_worker.work(options)
        assert again["adopted_edition_review"]["skipped"] == 1
        assert submitted == ["_rereview_job"] * (1 + int(old_pending))
        assert len(review_requests) == 2 + int(old_pending)
    with closing(SourceQueue(hub_state, database)) as queue:
        assert queue.db.execute("SELECT count(*) FROM source_review_versions").fetchone()[0] == 2 + int(old_pending)
        assert queue.db.execute("SELECT count(*) FROM source_acquisitions").fetchone()[0] == 1
        latest = json.loads(queue.db.execute("SELECT manifest FROM source_reviews").fetchone()[0])
        assert latest["review_policy"]["rules"] == [accepted]
