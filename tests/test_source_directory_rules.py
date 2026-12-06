"""Compile reviewed scopes from real synthetic parser receipts after release."""
from contextlib import closing
from copy import deepcopy
import hashlib
import json
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from creeperman import source_directory_rules as rules, source_review
from creeperman.core import canonical, sha
from creeperman.source_execution import parse_to_file
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task
from test_source_media import iso_file
from test_source_pdf import review_pdf
from test_source_review import fixture_config, rule as review_rule


@pytest.fixture(autouse=True)
def isolated_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def retained(tmp_path, raw, fmt, *, initial_rules=(), hub=None):
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = list(initial_rules)
    original, parsed, initial = [tmp_path / name for name in ("original", "parsed.jsonl", "initial.jsonl")]
    original.write_bytes(raw)
    queue_state, worker_state = tmp_path / "hub", tmp_path / "worker"
    descriptor = target_task({"schema": "source-execution-v1", "source_id": "synthetic-directory",
        "origin_family": "synthetic-fixture-family", "source_url": "https://custodian.example.org/originals/edition",
        "format": fmt, "acquisition": "remote", "expected_bytes": len(raw),
        "checksums": {"sha1": hashlib.sha1(raw).hexdigest()}}, coverage="1996")
    with closing(SourceQueue(queue_state)) as queue:
        queue.enqueue(descriptor)
        item, = queue.claim("fixture-worker", 1, [fmt], "claim")["items"]
        bound = {**item["task"], "input": {"sha256": sha(original), "bytes": len(raw)}}
        manifest = parse_to_file(bound, original, parsed)
        review = source_review.review_to_file(bound, manifest, parsed, original, initial,
            worker="fixture-worker", config=config)
        cache = {**bound["input"], "worker": "fixture-worker", "path": str(original)}
        body = {"worker": "fixture-worker", "token": item["token"], "manifest": manifest,
                "review": review, "raw_cache": cache}
        if hub is None:
            queue.upload_path(item["token"], manifest["result"]["sha256"], "fixture-worker").write_bytes(parsed.read_bytes())
            queue.upload_path(item["token"], review["result"]["sha256"], "fixture-worker").write_bytes(initial.read_bytes())
            acknowledged = queue.complete("fixture-worker", item["token"], manifest, cache, review)
        else:
            hub.upload("fixture-worker", item["token"], parsed, manifest["result"])
            hub.upload("fixture-worker", item["token"], initial, review["result"])
            acknowledged = hub.call("complete", body)
    job = {**item, "phase": "finished", "acknowledgement": acknowledged,
        "outbox": {"route": "complete", "result_path": str(parsed), "review_path": str(initial),
            "body": body}}
    job_path = worker_state / "jobs" / item["token"] / "job.json"
    job_path.parent.mkdir(parents=True)
    job_path.write_bytes(canonical(job))
    (worker_state / "binding.json").write_bytes(canonical({"worker": "fixture-worker", "hub": "https://fixture.invalid"}))
    original.unlink()
    return {"worker_state": worker_state, "queue_state": queue_state, "job": job, "job_path": job_path,
            "bound": bound, "manifest": manifest, "parsed": parsed, "original": original,
            "initial": initial, "config": config}


def specification(data, **scope):
    return {"id": "synthetic-reviewed-edition", "profile": "dated_pdf_directory",
        "reviewer": "synthetic-edition-review", "reason": "explicit synthetic directory contract",
        "edition_year": 1996, "date_locator": "synthetic edition imprint, page 1",
        "year_semantics": "selected entries list websites in this verified synthetic edition",
        "source_url": data["bound"]["source_url"], "input_sha256": data["bound"]["input"]["sha256"],
        "page_numbers": [1], "reviewed_all_selected_entries": True, **scope}


def rereview(data, rule):
    output = data["parsed"].parent / "updated-review.jsonl"
    result = source_review.review_to_file(data["bound"], data["manifest"], data["parsed"], data["original"], output,
        worker="fixture-worker", config=rules.install_rule(data["config"], rule), committed_source=data["job"])
    checked = source_review.validate_review_manifest(data["job"]["task"], data["manifest"], result, output)
    assert checked["stats"] == result["stats"]
    return result


def test_worker_pdf_compiles_once_from_one_parser_read_then_reviews_released_original(tmp_path, monkeypatch):
    data = retained(tmp_path, review_pdf(printed="www.new.com and http://same.org/",
                                      uri="https://publisher.com/", pages=2), "pdf")
    rows = [json.loads(raw)["record"] for raw in data["parsed"].read_bytes().splitlines()]
    selected = [row for row in rows if row["pdf_page"]["page_number"] == 1 and row["hostname"] != "publisher.com"]
    spec = specification(data, entry_selectors=[source_review.directory_entry_selector(row) for row in selected])
    before = data["job_path"].read_bytes()
    reads, preparations = [], []
    original_open, prepare = Path.open, rules._prepared_rule

    def guarded(path, *args, **kwargs):
        assert path not in (data["original"], data["initial"]), "rule compiler must not read originals or old sidecars"
        if path == data["parsed"]:
            reads.append(path)
        return original_open(path, *args, **kwargs)

    def counted(task, rule):
        preparations.append(rule["id"])
        return prepare(task, rule)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", guarded)
        patch.setattr(rules, "_prepared_rule", counted)
        item = rules.load_source(job=data["job"]["id"], worker_state=data["worker_state"])
        report = rules.build_rule(item, spec)
    assert len(reads) == len(preparations) == 1
    assert report["counts"]["selected_records"] == report["counts"]["selected_unique_hosts"] == 2
    assert report["counts"]["structurally_qualifiable_entries"] == 2
    assert report["skipped_by_reason"] == {"outside_selected_entries": 1, "outside_selected_pages": 3}
    assert report["rule"]["page_numbers"] == [1]
    assert report["parser_bytes_read"] == data["manifest"]["result"]["bytes"]
    assert report["original_bytes_read"] == report["http_requests"] == 0
    assert report["qualified_new_eed"] is report["qualified_new_host_years"] is None
    assert data["job_path"].read_bytes() == before
    reviewed = rereview(data, report["rule"])
    assert reviewed["stats"]["source_reviewable_keys"] == 2
    assert reviewed["stats"]["baseline_keys"] == reviewed["stats"]["local_new_keys"] == 1
    assert reviewed["original_availability"]["state"] == "not_retained"
    assert not data["original"].exists()


def test_hub_iso_prefix_becomes_exact_members_and_completed_sha1_binds_edition(tmp_path):
    image = iso_file(tmp_path, [("/HTML/A.HTM;1", b'<a href="http://one.com/">entry one</a>'),
        ("/HTML/B.HTM;1", b'<a href="http://two.com/">entry two</a><img src="http://asset.com/a.png">'),
        ("/HTML2/A.HTM;1", b'<a href="http://other.com/">outside reviewed subtree</a>')])
    data = retained(tmp_path, image.read_bytes(), "iso9660")
    image.unlink()
    spec = specification(data, profile="dated_media_directory", iso_namespace="iso_path",
        entry_format="html_navigation", member_prefix="/HTML/", source_bytes=data["bound"]["input"]["bytes"],
        checksums=data["job"]["task"]["checksums"])
    spec.pop("input_sha256")
    spec.pop("page_numbers")
    item = rules.load_source(job=data["job"]["id"], queue_state=data["queue_state"])
    report = rules.build_rule(item, spec)
    assert report["binding"]["method"] == "completed_task_checksums_and_size"
    assert report["rule"]["input_sha256"] == data["bound"]["input"]["sha256"]
    assert report["rule"]["member_paths"] == ["/HTML/A.HTM;1", "/HTML/B.HTM;1"]
    assert "entry_selectors" not in report["rule"]
    assert report["selection_mode"] == "reviewed_whole_iso_members"
    assert report["counts"]["selected_records"] == 3
    assert report["counts"]["structurally_qualifiable_entries"] == 2
    assert report["skipped_by_reason"] == {"outside_selected_members": 1, "entry_does_not_meet_directory_structure": 1}
    assert rereview(data, report["rule"])["stats"]["source_reviewable_keys"] == 2


def test_cli_writes_new_config_and_same_rule_is_idempotent_but_conflict_is_rejected(tmp_path, capsys):
    data = retained(tmp_path, review_pdf(printed="www.new.com", uri="MENU.PDF"), "pdf")
    spec_path, config_path = tmp_path / "edition.json", tmp_path / "node.json"
    spec_path.write_bytes(canonical(specification(data)))
    config_path.write_bytes(canonical(data["config"]))
    original_config = config_path.read_bytes()
    first, second = tmp_path / "node-reviewed.json", tmp_path / "node-reviewed-again.json"
    args = ["--worker-state", str(data["worker_state"]), "--job", data["job"]["id"], "--spec", str(spec_path)]
    assert rules.main([*args, "--config", str(config_path), "--out", str(first)]) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["output_kind"] == "node_configuration" and summary["qualified_new_eed"] is None
    assert rules.main([*args, "--config", str(first), "--out", str(second)]) == 0
    capsys.readouterr()
    assert json.loads(first.read_bytes()) == json.loads(second.read_bytes())
    assert len(json.loads(first.read_bytes())["source_review"]["rules"]) == 1
    assert config_path.read_bytes() == original_config
    conflict = json.loads(first.read_bytes())
    conflict["source_review"]["rules"][0]["reason"] = "different adjudication"
    config_path.write_bytes(canonical(conflict))
    destination = tmp_path / "conflict.json"
    with pytest.raises(ValueError, match="different content"):
        rules.main([*args, "--config", str(config_path), "--out", str(destination)])
    assert not destination.exists()
    with pytest.raises(FileExistsError):
        rules.main([*args, "--out", str(first)])
    assert len(json.loads(first.read_bytes())["source_review"]["rules"]) == 1


def test_source_identity_completion_and_full_parser_are_required(tmp_path):
    data = retained(tmp_path, review_pdf(printed="www.new.com", uri="MENU.PDF"), "pdf")
    item = rules.load_source(job=data["job"]["id"], worker_state=data["worker_state"])
    spec = specification(data)
    for change, message in [({"source_url": "https://other.example/edition"}, "source_url"),
                            ({"input_sha256": "0" * 64}, "SHA-256"),
                            ({"input_sha256": None}, "identity requires"),
                            ({"source_bytes": 1}, "byte size"),
                            ({"checksums": {"md5": "0" * 32}}, "not bound"),
                            ({"checksums": {"sha1": "0" * 40}}, "not bound")]:
        with pytest.raises(ValueError, match=message):
            rules.build_rule(item, {**spec, **change})
    with pytest.raises(ValueError, match="unknown source job"):
        rules.load_source(job="not-this-job", worker_state=data["worker_state"])
    unfinished = deepcopy(item)
    unfinished["committed_source"]["acknowledgement"]["status"] = "stale"
    with pytest.raises(ValueError, match="acknowledged"):
        rules.build_rule(unfinished, spec)
    with pytest.raises(ValueError, match="another node"):
        rules.build_rule({**item, "parser_local": False}, spec)
    with pytest.raises(ValueError, match="full retained parser"):
        rules.build_rule({**item, "parser_cache": None}, spec)
    with pytest.raises(ValueError, match="explicitly approve"):
        rules.build_rule(item, {key: value for key, value in spec.items() if key != "reviewed_all_selected_entries"})


def test_empty_scope_or_damaged_retained_parser_never_emits_a_rule(tmp_path):
    data = retained(tmp_path, review_pdf(printed="www.new.com", uri="MENU.PDF"), "pdf")
    item = rules.load_source(job=data["job"]["id"], worker_state=data["worker_state"])
    spec = specification(data)
    with pytest.raises(ValueError, match="no retained directory entries"):
        rules.build_rule(item, {**spec, "page_numbers": [2]})
    with pytest.raises(ValueError, match="no retained directory entries"):
        rules.build_rule(item, {**spec, "entry_selectors": []})
    data["parsed"].write_bytes(data["parsed"].read_bytes().replace(b"www.new.com", b"www.bad.com"))
    with pytest.raises(ValueError, match="SHA-256 or byte size"):
        rules.build_rule(item, spec)
    data["parsed"].unlink()
    with pytest.raises(FileNotFoundError):
        rules.build_rule(item, spec)


def export_bundle(path, data, *, job=None, result=None):
    """Use the exported worker layout, whose directory is not the actual job ID."""
    prefix = "exported-worker-directory/"
    with ZipFile(path, "w", compression=ZIP_DEFLATED) as bundle:
        bundle.writestr(prefix + "job.json", canonical(data["job"] if job is None else job))
        bundle.writestr(prefix + "result.manifest.json", canonical({"manifest": data["manifest"]}))
        bundle.writestr(prefix + "result.jsonl", data["parsed"].read_bytes() if result is None else result)
    return prefix


def test_retained_bundle_cli_streams_one_parser_without_restoring_worker_or_original(tmp_path, monkeypatch, capsys):
    data = retained(tmp_path, review_pdf(printed="www.new.com and http://same.org/", uri="MENU.PDF"), "pdf")
    archive, spec_path, config_path, destination = [tmp_path / name for name in
        ("export.zip", "edition.json", "node.json", "new-node.json")]
    prefix = export_bundle(archive, data)
    original_job = data["job_path"].read_bytes()
    data["parsed"].unlink()  # The producer's path is intentionally unavailable.
    spec_path.write_bytes(canonical(specification(data)))
    config_path.write_bytes(canonical(data["config"]))
    opened, qualified = [], []
    zip_open, qualification = ZipFile.open, rules._qualification

    def opened_member(bundle, name, *args, **kwargs):
        opened.append(name)
        return zip_open(bundle, name, *args, **kwargs)

    def with_pdf_evidence(task, record, rule):
        assert record["pdf_references"] and record["context"]
        qualified.append(record["hostname"])
        return qualification(task, record, rule)

    monkeypatch.setattr(ZipFile, "open", opened_member)
    monkeypatch.setattr(rules, "_qualification", with_pdf_evidence)
    assert rules.main(["--retained-bundle", str(archive), "--job", data["job"]["id"],
        "--spec", str(spec_path), "--config", str(config_path), "--out", str(destination)]) == 0
    report = json.loads(capsys.readouterr().out)
    assert opened.count(prefix + "result.jsonl") == 1
    assert set(qualified) == {"www.new.com", "same.org"}
    assert report["retained_bundle"]["parser_member"] == prefix + "result.jsonl"
    assert report["retained_bundle"]["producer"] == {
        "worker": "fixture-worker", "result_path": str(data["parsed"])}
    assert report["parser_bytes_read"] == data["manifest"]["result"]["bytes"]
    assert report["original_bytes_read"] == report["http_requests"] == report["writes_to_source_state"] == 0
    assert report["output_kind"] == "node_configuration"
    assert len(json.loads(destination.read_bytes())["source_review"]["rules"]) == 1
    assert data["job_path"].read_bytes() == original_job
    assert not data["original"].exists() and not data["parsed"].exists()
    assert not (tmp_path / prefix).exists()
    with pytest.raises(ValueError, match="unknown source job"):
        rules.load_source(job="exported-worker-directory", retained_bundle=archive)


@pytest.mark.parametrize("damage", ["result_hash", "not_committed"])
def test_retained_bundle_requires_the_committed_result_before_emitting_rule(tmp_path, damage):
    data = retained(tmp_path, review_pdf(printed="www.new.com", uri="MENU.PDF"), "pdf")
    archive, spec_path, destination = [tmp_path / name for name in ("export.zip", "edition.json", "rule.json")]
    job = deepcopy(data["job"])
    raw = data["parsed"].read_bytes()
    if damage == "result_hash":
        raw = raw.replace(b"www.new.com", b"www.bad.com")
    else:
        job["acknowledgement"]["status"] = "stale"
    export_bundle(archive, data, job=job, result=raw)
    spec_path.write_bytes(canonical(specification(data)))
    with pytest.raises(ValueError, match="SHA-256 or byte size" if damage == "result_hash" else "acknowledged"):
        rules.main(["--retained-bundle", str(archive), "--job", data["job"]["id"],
            "--spec", str(spec_path), "--out", str(destination)])
    assert not destination.exists()


def test_7975_pdf_member_rule_fits_real_http_complete_and_rereview_without_queue_reset(tmp_path):
    from decimal import Decimal
    from creeperman.source_hub import JSON_BYTES
    from creeperman.source_settlement import Coordinator
    from creeperman.source_worker import Hub
    from test_source_hub import serving, TOKEN

    member_count = 7975
    paths = [f"/CATALOG/PUBFILES/{number // 100:04d}/{number:06d}.PDF;1" for number in range(member_count)]
    member = review_pdf(printed="www.new.com", uri="http://www.new.com/")
    image = iso_file(tmp_path, [(path, member) for path in paths])
    raw = image.read_bytes()
    image.unlink()
    # A previously reviewed, different original already occupies the public
    # policy. This exercises complete's full policy and later the combined
    # policy, rather than measuring a standalone path array or padded text.
    previous = review_rule("dated_media_directory", id="synthetic-previous-directory",
        input_sha256="0" * 64, edition_sha256="0" * 64, edition_year=1996,
        date_semantics="reviewed_media_directory_edition", date_locator="previous synthetic edition imprint",
        year_semantics="previous synthetic reviewed directory", iso_namespace="iso_path",
        entry_format="pdf_review_first_page", member_paths=paths)
    with serving(tmp_path) as server, closing(Hub(f"http://127.0.0.1:{server.server_port}", TOKEN)) as hub:
        data = retained(tmp_path, raw, "iso9660", initial_rules=[review_rule(), previous], hub=hub)
        assert data["job"]["acknowledgement"]["status"] == "committed"
        initial_body = data["job"]["outbox"]["body"]
        complete_bytes = len(canonical(initial_body))
        assert member_count * 30 < complete_bytes < JSON_BYTES
        item = rules.load_source(job=data["job"]["id"], worker_state=data["worker_state"])
        spec = specification(data, profile="dated_media_directory", iso_namespace="iso_path",
            entry_format="pdf_review_first_page", member_prefix="/CATALOG/PUBFILES/")
        spec.pop("page_numbers")
        report = rules.build_rule(item, spec)
        assert report["counts"]["selected_records"] == report["counts"]["rule_members"] == member_count
        assert report["counts"]["structurally_qualifiable_entries"] == member_count
        assert report["counts"]["rule_selectors"] == 0 and "entry_selectors" not in report["rule"]
        updated = rereview(data, report["rule"])
        output = data["parsed"].parent / "updated-review.jsonl"
        body = {"worker": "fixture-worker", "token": data["job"]["token"], "review": updated,
                "parser_cache": {"worker": "fixture-worker", "path": str(data["parsed"]), **data["manifest"]["result"]}}
        review_bytes = len(canonical(body))
        assert complete_bytes < review_bytes < JSON_BYTES
        hub.upload("fixture-worker", data["job"]["token"], output, updated["result"])
        assert hub.call("review", body)["status"] == "committed"
        configured = rules.install_rule(data["config"], report["rule"])
        with closing(Coordinator(configured, queue_state=data["queue_state"])) as coordinator:
            settled = coordinator.tick()
            assert settled["errors"] == [] and len(settled["receipts"]) == 1
            assert settled["receipts"][0]["new_count"] == 1
            assert Decimal(settled["receipts"][0]["net_eed"]) == Decimal("0.6321")
            assert hub.call("review", body)["status"] == "duplicate"
            assert hub.call("complete", initial_body)["status"] == "duplicate"
            assert coordinator.tick()["receipts"] == []
            assert coordinator.f.db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 1
        with server.queue() as queue:
            assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 1
            assert queue.db.execute("SELECT count(*) FROM source_review_versions").fetchone()[0] == 2
            assert queue.db.execute("SELECT state FROM source_jobs").fetchone()[0] == "parsed"
        print(json.dumps({"synthetic_directory_members": member_count, "inline_limit_bytes": JSON_BYTES,
            "complete_control_bytes": complete_bytes, "combined_policy_review_control_bytes": review_bytes,
            "emitted_exact_member_paths": len(report["rule"]["member_paths"]), "redundant_entry_selectors": 0}))
