"""Synthetic review fixtures: local decisions never claim production additions."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import threading

import pytest

from creeperman.core import YEARS, audit_binding, canonical, sha
from creeperman import source_review
from creeperman.source_execution import parse_to_file
from creeperman.source_review import compact_delivery_safe, review_to_file, validate_review_manifest


@pytest.fixture(autouse=True)
def isolated_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def cdx(host="new.com", year=1999, **fields):
    return f'com,new)/ {year}0101000000 '.encode() + canonical({"url": f"http://{host}/", "status": "200", "mime": "text/html", **fields})


def fixture_config(tmp_path, *, prior=()):
    spec = importlib.util.spec_from_file_location("source_review_fixture", Path(__file__).parents[1] / "examples" / "make_fixture.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    baseline, audit, model, _ = module.make(tmp_path / "authority")
    authority, _ = audit_binding(audit, model)
    ledger = tmp_path / "reviewed.jsonl"
    ledger.write_bytes(b"".join(canonical({"hostname": h, "year": y, "authority": authority["id"],
        "validation_status": "verified_web_year", "rule_version": "fixture-rules"}) for h, y in prior))
    pointer = tmp_path / "current-reviewed.json"
    pointer.write_bytes(canonical({"ledger": ledger.name, "sha256": sha(ledger), "authority": authority["id"]}))
    return {"state": str(tmp_path / "node-state"), "baseline": str(baseline), "audit": str(audit), "model": str(model),
            "reviewed_pointer": str(pointer), "data_kind": "synthetic_fixture",
            "source_review": {"rule_version": "fixture-rules", "rules": []}}


def rule(profile="capture_index", **extra):
    return {"id": "synthetic-custodian-" + profile, "profile": profile, "origin_family": "synthetic-fixture-family",
            "trusted_scope": {"origin": "https://custodian.example.org", "path_prefix": "/originals/"},
            "reviewer": "synthetic-review-test", "reason": "explicit synthetic fixture contract",
            "date_semantics": "archive_capture_timestamp", **extra}


def parsed(tmp_path, raw, fmt="cdxj", **extra):
    tmp_path.mkdir(parents=True, exist_ok=True)
    original, output = tmp_path / "original", tmp_path / "parsed.jsonl"
    original.write_bytes(raw)
    task = {"schema": "source-execution-v1", "source_id": "synthetic-fixture", "origin_family": "synthetic-fixture-family",
            "source_url": "https://custodian.example.org/originals/fixture", "format": fmt,
            "input": {"sha256": sha(original), "bytes": len(raw)}, **extra}
    proof = {}
    manifest = parse_to_file(task, original, output, verification=proof)
    return task, manifest, output, original, proof


def review(parts, config=None, **kwargs):
    task, manifest, parsed_path, original, proof = parts
    output = parsed_path.parent / "review.jsonl"
    result = review_to_file(task, manifest, parsed_path, original, output, worker="synthetic-worker",
        config=config, original_verification=proof["original"], parsed_verification=proof["parsed"], **kwargs)
    checked = validate_review_manifest(task, manifest, result, output)
    assert checked["stats"] == result["stats"]
    return result, [json.loads(line) for line in output.read_bytes().splitlines()]


def test_bundled_tld_snapshot_preserves_bound_bytes_in_windows_style_checkout(tmp_path, monkeypatch):
    git_binary = shutil.which("git")
    if git_binary is None:
        pytest.skip("Git is required to exercise checkout conversion")
    repository = Path(__file__).resolve().parents[1]
    checkout = tmp_path / "checkout"
    (checkout / "config").mkdir(parents=True)
    snapshot = checkout / "config" / source_review.DEFAULT_TLDS.name
    original = source_review.DEFAULT_TLDS.read_bytes()
    assert hashlib.sha256(original).hexdigest() == source_review.DEFAULT_TLDS_SHA256
    snapshot.write_bytes(original)
    (checkout / ".gitattributes").write_bytes((repository / ".gitattributes").read_bytes())
    control = checkout / "unbound-control.txt"
    control.write_bytes(original)

    def git(*args):
        return subprocess.run([git_binary, "-C", str(checkout), "-c", "core.safecrlf=false", *args],
                              check=True, capture_output=True)
    git("init", "-q")
    git("-c", "core.autocrlf=false", "add", ".gitattributes", "config/" + snapshot.name, control.name)
    snapshot.unlink()
    control.unlink()
    git("-c", "core.autocrlf=true", "-c", "core.eol=crlf", "checkout-index", "--all", "--force")
    assert control.read_bytes() == original.replace(b"\n", b"\r\n")  # The checkout really applied conversion.
    assert snapshot.read_bytes() == original
    assert sha(snapshot) == source_review.DEFAULT_TLDS_SHA256

    monkeypatch.setattr(source_review, "DEFAULT_TLDS", snapshot)
    context = source_review.ReviewContext({}, checkout, tmp_path / "verified-cache")
    try:
        assert len(context.tlds) == 1435
        assert not any("hostname_semantics_unavailable" in diagnostic for diagnostic in context.diagnostics)
    finally:
        context.close()
    # Attribute protection must not be replaced by permissive verification:
    # edits to the retained bytes still invalidate the published digest.
    snapshot.write_bytes(control.read_bytes())
    damaged = source_review.ReviewContext({}, checkout, tmp_path / "damaged-cache")
    try:
        assert damaged.tlds == set()
        assert "hostname_semantics_unavailable: TLD snapshot digest mismatch" in damaged.diagnostics
    finally:
        damaged.close()


def test_review_contexts_do_not_retire_other_threads_baseline_handles(tmp_path):
    config = fixture_config(tmp_path)
    parent = source_review._context(config, tmp_path / "parent-cache")
    assert parent.index is not None
    rendezvous = threading.Barrier(2)
    def use_baseline(name):
        cache = tmp_path / name
        context = source_review._context(config, cache)
        rendezvous.wait(timeout=5)
        assert context.index is not None
        assert context.index.contains(1999, "same.org")
        assert source_review._context(config, cache) is context
        return context
    with ThreadPoolExecutor(2) as pool:
        left = pool.submit(use_baseline, "left-cache")
        right = pool.submit(use_baseline, "right-cache")
        contexts = [left.result(timeout=10), right.result(timeout=10)]
    assert contexts[0] is not contexts[1]
    assert parent.index is not None and parent.index.contains(1999, "same.org")
    # Keeping the completed result objects alive must not retain file handles
    # after their owning executor threads have exited.
    assert all(context.index is None for context in contexts)


def test_default_unique_coarse_screen_and_semantic_exclusion_ledger(tmp_path):
    parts = parsed(tmp_path, cdx() * 66 + cdx("www.new.com") + cdx("new.com", 2000)
                   + cdx("broken.example.org.example.org") + cdx("strange.notarealtld"))
    result, rows = review(parts)
    assert result["stats"]["unique_host_years"] == 4
    assert result["stats"]["duplicate_host_year_records"] == 65
    assert result["stats"]["pending_keys"] == 4
    assert result["stats"]["excluded_records"] == 1
    assert result["stats"]["source_reviewable_keys"] == 0
    assert result["local_settlement"] is None
    assert result["qualified_new_eed"] is None
    assert [r["records"] for r in rows if r["record_type"] == "host_year"] == [1, 66, 1, 1]
    repeated = next(r for r in rows if r["record_type"] == "host_year"
                    and r["hostname"] == "broken.example.org.example.org")
    assert repeated["hostname_diagnostics"] == ["immediately_duplicated_terminal_suffix"]
    assert {r["reason"] for r in rows if r["record_type"] == "exclusion"} == {
        "unrecognized_terminal_tld"}
    assert all(r["source_sha256"] == parts[0]["input"]["sha256"] for r in rows if r["record_type"] == "exclusion")


def test_full_local_adjudication_exact_baseline_and_A_delta(tmp_path, monkeypatch):
    config = fixture_config(tmp_path, prior=[("prior.org", 1999)])
    config["source_review"]["rules"] = [rule()]
    parts = parsed(tmp_path / "job", cdx("same.org", 1998) + cdx("prior.org") + cdx() * 66
                   + cdx("www.new.com") + cdx("new.com", 2000))
    calls = []
    contains = source_review.BaselineIndex.contains
    def count(self, y, h):
        calls.append((y, h))
        return contains(self, y, h)
    monkeypatch.setattr(source_review.BaselineIndex, "contains", count)
    result, rows = review(parts, config, cache=tmp_path / "shared-cache")
    assert result["data_kind"] == "synthetic_fixture"
    assert len(calls) == 6  # One A key, then five distinct source keys.
    assert result["stats"]["source_reviewable_keys"] == 5
    assert result["stats"]["local_new_keys"] == 3
    assert result["stats"]["baseline_keys"] == result["stats"]["already_reviewed_keys"] == 1
    assert result["stats"]["pending_keys"] == 0
    report = result["local_settlement"]
    assert report["new_by_year"]["1999"] == 2
    assert report["new_by_year"]["2000"] == 1
    assert report["local_reviewed_new_eed"] == "1.8963"
    assert report["files"]["1999"] == hashlib.sha256(b"new.com\nwww.new.com\n").hexdigest()
    assert (tmp_path / "node-state" / "baseline-index").is_dir()
    assert not (tmp_path / "shared-cache" / "baseline").exists()
    decision_bytes = b"".join(canonical(r["decision"]) for r in rows if r["disposition"] == "local_new")
    assert report["decisions_sha256"] == hashlib.sha256(decision_bytes).hexdigest()
    assert all("source_path" not in r["decision"] for r in rows)
    assert all(r["decision"]["original_location"]["worker"] == "synthetic-worker" for r in rows)
    # Replay uses the immutable completed sidecar, not another B/A scan.
    again, _ = review(parts, config, cache=tmp_path / "shared-cache")
    assert again == result and len(calls) == 6
    # A second file keeps open B handles and reuses the validated A index.
    second = parsed(tmp_path / "second", cdx("another.com"))
    review(second, config, cache=tmp_path / "shared-cache")
    assert calls[-1] == (1999, "another.com") and len(calls) == 7


@pytest.mark.parametrize("fmt", ["cdx", "arc"])
def test_native_archive_adapters_require_bound_policy_and_keep_exact_keys(tmp_path, fmt):
    if fmt == "cdx":
        raw = b' CDX N b a m s k r M S V g\n' + b'com,new)/ 19990102030405 http://www.new.com/ text/html 200 ABC - - 123 0 capture.arc.gz\n' * 66
        profile = "capture_index"
    else:
        payload = b'HTTP/1.0 200 OK\r\nContent-Type: text/html\r\n\r\n<a href="http://unverified.com/">reference</a>'
        raw = b'http://www.new.com/ 192.0.2.1 19990102030405 text/html ' + str(len(payload)).encode() + b'\n' + payload + b'\n'
        profile = "native_page"
    parts = parsed(tmp_path / "original", raw, fmt)
    config = fixture_config(tmp_path / "policy")
    result, _ = review(parts, config)
    assert result["stats"]["source_reviewable_keys"] == 0
    config["source_review"]["rules"] = [rule(profile)]
    result, rows = review(parts, config)
    qualified = [row for row in rows if row.get("disposition") == "local_new"]
    assert result["stats"]["source_reviewable_keys"] == result["stats"]["local_new_keys"] == 1
    assert qualified[0]["hostname"] == "www.new.com" and qualified[0]["year"] == 1999
    assert result["local_settlement"]["local_reviewed_new_eed"] == "0.6321"
    if fmt == "arc":
        assert result["stats"]["undated_records"] == 1
    else:
        assert result["stats"]["duplicate_host_year_records"] == 65


def test_unknown_custodian_and_source_metadata_cannot_self_authorize(tmp_path):
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [rule()]
    parts = parsed(tmp_path / "unknown", cdx(), source_url="https://untrusted.example.org/originals/fixture")
    result, rows = review(parts, config)
    assert rows[0]["review_status"] == "pending"
    assert result["stats"]["local_new_keys"] == 0
    parts = parsed(tmp_path / "status", cdx(status="404") + cdx("pdf.example.org", mime="application/pdf"))
    result, rows = review(parts, config)
    assert all(r["review_status"] == "pending" for r in rows)
    assert result["stats"]["reviewable_sources"] == 0


def test_baseline_only_screening_still_marks_unreviewed_keys_pending(tmp_path):
    config = fixture_config(tmp_path)
    result, rows = review(parsed(tmp_path / "job", cdx("same.org") + cdx()), config)
    assert result["stats"]["baseline_keys"] == 1
    assert result["stats"]["pending_keys"] == 2
    assert result["stats"]["source_reviewable_keys"] == 0
    assert all(r["review_status"] == "pending" for r in rows)


def test_current_html_and_historical_outlinks_do_not_inherit_target_year(tmp_path):
    current, rows = review(parsed(tmp_path / "current", b'<h1>1998</h1><a href="http://target.example.org/">web corpus</a>',
                                  fmt="html", publication_year=1998, year_mentions=[1998]))
    assert current["stats"]["unique_host_years"] == 0
    assert current["stats"]["undated_records"] == current["stats"]["evidence_gap_records"] == 1
    assert rows[0]["record_type"] == "evidence_gap" and rows[0]["year"] is None
    assert rows[0]["qualification"]["missing_facts"] == ["bound_source_profile", "website_year_witness"]
    page = canonical({"source_original_url": "http://source.example.org/", "observed_year": 1998,
                      "html": '<a href="http://target.example.org/">target</a>'})
    historic, rows = review(parsed(tmp_path / "historical", page, fmt="pages-jsonl"))
    assert historic["stats"]["unique_host_years"] == 1
    assert historic["stats"]["undated_records"] == 1
    assert rows[0]["hostname"] == "source.example.org" and rows[0]["review_status"] == "pending"


def test_directory_edition_binding_does_not_turn_generic_path_into_year(tmp_path):
    config = fixture_config(tmp_path)
    raw = b'<RDF xmlns:r="urn:r"><ExternalPage r:about="http://new.com/"/></RDF>'
    parts = parsed(tmp_path / "directory", raw, fmt="dmoz-rdf")
    config["source_review"]["rules"] = [rule("dated_directory", edition_year=1999, date_locator="edition metadata")]
    result, rows = review(parts, config)
    assert result["stats"]["undated_records"] == result["stats"]["evidence_gap_records"] == 1
    assert rows[0]["record_type"] == "evidence_gap" and rows[0]["year"] is None
    assert rows[0]["qualification"]["missing_facts"] == ["edition_sha256_required"]
    config["source_review"]["rules"][0]["edition_sha256"] = parts[0]["input"]["sha256"]
    result, rows = review(parts, config)
    assert rows[0]["year"] == 1999 and rows[0]["disposition"] == "local_new"
    assert rows[0]["decision"]["evidence_type"] == "historical_directory"
    assert rows[0]["decision"]["evidence"]["observed_year"] is None


def test_native_warc_recomputes_actual_time_and_only_qualifies_source(tmp_path):
    from warcio.statusandheaders import StatusAndHeaders
    from warcio.warcwriter import WARCWriter
    buffer = io.BytesIO()
    writer = WARCWriter(buffer, gzip=True)
    record = writer.create_warc_record("http://new.com/", "response",
        payload=io.BytesIO(b'<a href="http://target.example.org/">target</a>'),
        http_headers=StatusAndHeaders("200 OK", [("Content-Type", "text/html")], protocol="HTTP/1.1"),
        warc_headers_dict={"WARC-Date": "1999-01-01T00:00:00Z"})
    writer.write_record(record)
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [rule("native_page")]
    result, rows = review(parsed(tmp_path / "warc", buffer.getvalue(), fmt="warc"), config)
    assert result["stats"]["source_reviewable_keys"] == result["stats"]["local_new_keys"] == 1
    assert result["stats"]["undated_records"] == 1
    assert rows[0]["decision"]["date_semantics"] == "WARC-Date"


def test_review_checkpoint_resumes_without_duplicating_keys_or_records(tmp_path, monkeypatch):
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [rule()]
    parts = parsed(tmp_path / "job", cdx() * 3 + cdx("second.com") + cdx("third.com"))
    monkeypatch.setattr(source_review, "CHECKPOINT_RECORDS", 2)
    def interrupt(phase, counts):
        if phase == "reviewing_source":
            raise InterruptedError("synthetic stopped after durable checkpoint")
    with pytest.raises(InterruptedError):
        review(parts, config, progress=interrupt)
    state_path, = (tmp_path / "job").glob("review-*.sqlite")
    with closing(sqlite3.connect(state_path)) as db:
        checkpoint = json.loads(db.execute("SELECT v FROM meta WHERE k='state'").fetchone()[0])
        assert checkpoint["line"] == 2
    result, rows = review(parts, config)
    assert result["stats"]["reviewed_records"] == 5
    assert result["stats"]["duplicate_host_year_records"] == 2
    assert rows[0]["records"] == 3
    assert not list((tmp_path / "job").glob("review-*.sqlite*"))


def test_current_A_pointer_is_refreshed_without_renaming_old_local_delta(tmp_path):
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [rule()]
    parts = parsed(tmp_path / "job", cdx())
    first, _ = review(parts, config, cache=tmp_path / "shared")
    assert first["stats"]["local_new_keys"] == 1
    ledger = tmp_path / "reviewed.jsonl"
    ledger.write_bytes(canonical({"hostname": "new.com", "year": 1999, "authority": first["authority"]["id"],
        "validation_status": "verified_web_year", "rule_version": "fixture-rules"}))
    Path(config["reviewed_pointer"]).write_bytes(canonical({"ledger": ledger.name, "sha256": sha(ledger),
                                                          "authority": first["authority"]["id"]}))
    second, rows = review(parts, config, cache=tmp_path / "shared")
    assert second["stats"]["local_new_keys"] == 0 and rows[0]["disposition"] == "already_reviewed"
    assert second["reviewed_snapshot"] != first["reviewed_snapshot"]
    assert first["stats"]["local_new_keys"] == 1  # The older claim remains explicitly snapshot-bound.


def test_missing_baseline_and_bad_A_degrade_without_discarding_parser_result(tmp_path):
    config = fixture_config(tmp_path)
    config["baseline"] = str(tmp_path / "absent-baseline")
    config["source_review"]["rules"] = [rule()]
    result, rows = review(parsed(tmp_path / "job", cdx()), config)
    assert result["baseline_snapshot"] is None and result["local_settlement"] is None
    assert rows[0]["review_status"] == "verified_web_year" and rows[0]["disposition"] == "pending"
    assert rows[0]["membership"] == {"baseline": None, "reviewed": False}
    assert any("baseline_unavailable" in reason for reason in result["diagnostics"])


def test_received_sidecar_cannot_forge_counts_binding_or_decision_predicate(tmp_path):
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [rule()]
    parts = parsed(tmp_path / "job", cdx())
    result, rows = review(parts, config)
    tampered = deepcopy(result)
    tampered["stats"]["local_new_keys"] = 99
    with pytest.raises(ValueError, match="counts"):
        validate_review_manifest(parts[0], parts[1], tampered, parts[2].parent / "review.jsonl")
    rows[0]["decision"]["evidence"]["capture_status"] = "404"
    output = parts[2].parent / "review.jsonl"
    output.write_bytes(b"".join(canonical(r) for r in rows))
    tampered = deepcopy(result)
    tampered["result"] = {"sha256": sha(output), "bytes": output.stat().st_size}
    with pytest.raises(ValueError, match="declared rule"):
        validate_review_manifest(parts[0], parts[1], tampered, output)


def test_changed_input_cannot_reuse_parse_verification_receipt(tmp_path):
    parts = parsed(tmp_path, cdx())
    parts[3].write_bytes(cdx("changed.com"))
    with pytest.raises(ValueError, match="digest/size"):
        review(parts)


def test_compact_delivery_requires_complete_key_evidence_and_no_other_residuals(tmp_path):
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [rule()]
    pure = parsed(tmp_path / "pure", cdx() * 66)
    checked, _ = review(pure, config)
    assert compact_delivery_safe(pure[0], pure[1], checked)
    coarse, _ = review(pure)
    assert not compact_delivery_safe(pure[0], pure[1], coarse)
    for name, raw in (("malformed", cdx() + b"broken index row\n"),
                      ("extended", cdx() + cdx("extended.com", 2008)),
                      ("excluded", cdx() + cdx("bad.unknowntld")),
                      ("unreviewed", cdx() + cdx("error.com", status="404"))):
        parts = parsed(tmp_path / name, raw)
        checked, _ = review(parts, config)
        assert not compact_delivery_safe(parts[0], parts[1], checked)
    html = parsed(tmp_path / "html", b'<a href="https://dataset.example.org/new.cdxj">new source</a>', fmt="html")
    checked, _ = review(html, config)
    assert html[1]["stats"]["source_links"] > 0
    assert not compact_delivery_safe(html[0], html[1], checked)
