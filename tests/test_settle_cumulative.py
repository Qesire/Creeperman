"""Settlement is an exact annual delta from both the baseline and prior awards."""
import importlib
import importlib.util
import sqlite3
from decimal import Decimal
from pathlib import Path

import pytest

from creeperman.core import audit_binding, canonical, jsonl, sha
from creeperman.settle import settle
from creeperman.store import Store


@pytest.fixture
def inputs(tmp_path):
    spec = importlib.util.spec_from_file_location(
        "settle_fixture", Path(__file__).resolve().parents[1] / "examples/make_fixture.py")
    fixture = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fixture)
    base, audit, model, _ = fixture.make(tmp_path / "fixture")
    raw = tmp_path / "original.txt"
    raw.write_text("SYNTHETIC original only; not production evidence.\n")
    authority = audit_binding(audit, model)[0]["id"]

    def decision(h, y):
        return {"hostname":h, "year":y, "authority":authority,
                "rule_version":"fixture", "validation_status":"verified_web_year",
                "reviewer":"fixture", "reason":"synthetic source judgment",
                "evidence_id":f"fixture:{h}:{y}", "evidence_type":"historical_directory",
                "source_path":raw.name, "source_sha256":sha(raw), "record_locator":"line:1",
                "date_semantics":"synthetic issue year"}

    prior = tmp_path / "prior.jsonl"
    prior.write_bytes(b"")
    decisions = tmp_path / "decisions.jsonl"
    decisions.write_bytes(b"")
    return base, audit, model, raw, prior, decisions, decision


def test_subtract_prior_once_and_preserve_distinct_years_and_host_forms(tmp_path, inputs):
    base, audit, model, raw, prior, decisions, decision = inputs
    old = decision("new.com", 1998)
    prior.write_bytes(canonical(old) * 2 + canonical(decision("same.org", 1996)))
    batch = [old, old, decision("new.com", 1999), decision("www.new.com", 1998),
             decision("example.com", 1996)]
    decisions.write_bytes(b"".join(canonical(row) for row in batch))
    out = tmp_path / "settled"
    result = settle(base, audit, model, decisions, out, rule_version="fixture", reviewed=prior)
    assert result["new_by_year"]["1998"] == result["new_by_year"]["1999"] == 1
    assert sum(result["new_by_year"].values()) == 2
    assert result["already_reviewed_outside_by_year"]["1998"] == 1
    assert result["baseline_overlap_by_year"]["1996"] == 1
    assert (out / "1998.txt").read_text() == "www.new.com\n"
    assert (out / "1999.txt").read_text() == "new.com\n"
    assert Decimal(result["local_reviewed_new_eed"]) == Decimal("1.2642")
    assert Decimal(result["prior_outside_baseline_eed"]) == Decimal("0.6321")
    assert Decimal(result["cumulative_reviewed_eed"]) == Decimal("1.8963")
    assert result["reviewed_sha256"] == sha(prior)
    retained = [row for _, row in jsonl(out / "reviewed_decisions.jsonl")]
    assert len(retained) == len(batch)  # Keep evidence, even for an already awarded key.
    assert all((out / row["source_path"]).resolve() == raw for row in retained)


def test_settlement_replay_rejects_known_migrated_arc_filename(tmp_path, inputs):
    base, audit, model, raw, prior, decisions, decision = inputs
    row = {**decision("new.com", 1998), "evidence_type": "archive_replay",
           "manifest_hash": "fixture-replay", "ordinal": 1}
    decisions.write_bytes(canonical(row))
    store = Store(str(tmp_path / "catalog-store"))
    record = {"state": "replay_review", "hostname": "new.com", "year": 1998,
              "actual_original": "http://new.com/", "actual_timestamp": "19980101000000",
              "body_sha256": sha(raw), "response_ref": store.put(raw),
              "request_input": {"filename": "AWP-Roteiro-20090510220431-00003.arc.gz"}}
    catalog = tmp_path / "catalog.sqlite"
    with sqlite3.connect(catalog) as db:
        db.executescript("CREATE TABLE manifests(hash TEXT, authority TEXT);"
                         "CREATE TABLE results(manifest_hash TEXT, ordinal INTEGER, record TEXT);")
        db.execute("INSERT INTO manifests VALUES(?,?)", (row["manifest_hash"], row["authority"]))
        db.execute("INSERT INTO results VALUES(?,?,?)", (row["manifest_hash"], 1, canonical(record).decode()))
    args = dict(rule_version="fixture", reviewed=prior, db_path=catalog, store=store)
    out = tmp_path / "replay-settlement"
    with pytest.raises(ValueError, match="Roteiro migration replay"):
        settle(base, audit, model, decisions, out, **args)
    assert not out.exists()
    record["request_input"]["filename"] = "AWP-Other-20090510220431-00003.arc.gz"
    with sqlite3.connect(catalog) as db:
        db.execute("UPDATE results SET record=?", (canonical(record).decode(),))
    assert settle(base, audit, model, decisions, out, **args)["new_by_year"]["1998"] == 1


def test_zero_new_batch_uses_cumulative_progress_for_threshold(tmp_path, inputs):
    base, audit, model, _, prior, decisions, decision = inputs
    row = decision("new.com", 1998)
    prior.write_bytes(canonical(row))
    decisions.write_bytes(canonical(row))
    result = settle(base, audit, model, decisions, tmp_path / "settled",
                    rule_version="fixture", reviewed=prior)
    assert Decimal(result["local_reviewed_new_eed"]) == 0
    assert sum(result["new_by_year"].values()) == 0
    assert Decimal(result["cumulative_reviewed_eed"]) == Decimal("0.6321")
    assert result["meets_reference_minimum"] is True
    assert result["threshold_scope"] == "cumulative_reviewed_outside_baseline"


@pytest.mark.parametrize("change", [{"authority":"wrong"}, {"year":True},
                                   {"validation_status":"pending_review"},
                                   {"rule_version":"another-rule"}])
def test_unbound_prior_cannot_suppress_new_contribution(tmp_path, inputs, change):
    base, audit, model, _, prior, decisions, decision = inputs
    prior.write_bytes(canonical({**decision("new.com", 1998), **change}))
    out = tmp_path / "settled"
    with pytest.raises(ValueError, match="invalid cumulative reviewed"):
        settle(base, audit, model, decisions, out, rule_version="fixture", reviewed=prior)
    assert not out.exists()


def test_changed_prior_is_not_published(tmp_path, inputs, monkeypatch):
    base, audit, model, _, prior, decisions, decision = inputs
    module = importlib.import_module("creeperman.settle")
    original_sha = module.sha
    calls = 0

    def changing_sha(path):
        nonlocal calls
        if path == prior:
            calls += 1
            if calls == 2:
                prior.write_bytes(canonical(decision("late.com", 1998)))
        return original_sha(path)

    monkeypatch.setattr(module, "sha", changing_sha)
    out = tmp_path / "settled"
    with pytest.raises(ValueError, match="cumulative reviewed ledger changed"):
        settle(base, audit, model, decisions, out, rule_version="fixture", reviewed=prior)
    assert not out.exists()


def test_retained_store_object_can_be_settled_without_manual_copy(tmp_path, inputs):
    base, audit, model, raw, prior, decisions, decision = inputs
    store = Store(str(tmp_path / "store"))
    row = decision("new.com", 1998)
    row.pop("source_path")
    row["source_ref"] = store.put(raw)
    decisions.write_bytes(canonical(row))
    out = tmp_path / "settled"
    result = settle(base, audit, model, decisions, out, rule_version="fixture",
                    reviewed=prior, store=store)
    assert Decimal(result["local_reviewed_new_eed"]) == Decimal("0.6321")
    assert not (out / "verify-source").exists()
    row["source_sha256"] = "0" * 64
    decisions.write_bytes(canonical(row))
    with pytest.raises(ValueError, match="source reference hash mismatch"):
        settle(base, audit, model, decisions, tmp_path / "bad-settlement", rule_version="fixture",
               reviewed=prior, store=store)


def test_competition_export_routes_without_merging_exact_host_forms(tmp_path, inputs):
    from creeperman.competition_export import export

    base, audit, model, _, _, decisions, decision = inputs
    rows = [
        decision("new.com", 1998),
        decision("www.new.com", 1998),
        decision("www.new.com", 1998),
        decision("example.com", 1996),
        decision("new.com", 2002),
        {"hostname": "lead.com", "validation_status": "pending_review"},
        {**decision("false.com", 1998), "original_url": "http://www.false.com"},
        {**decision("excluded.com", 1998), "origin_family": "CC-MAIN-2024-10"},
        {"hostname": "crawl-lead.com", "source_url": "https://data.commoncrawl.org/crawl-data/"},
    ]
    decisions.write_bytes(b"".join(map(canonical, rows)))
    out = tmp_path / "export"
    result = export([decisions], base, audit, model, out)
    assert (out / "main" / "1998.txt").read_text() == "new.com\nwww.new.com\n"
    assert (out / "extended_years" / "2002.txt").read_text() == "new.com\n"
    assert result["by_year"]["2002"]["local_net_eed"] is None
    assert result["by_year"]["1998"]["local_net_eed"] == "1.2642"
    assert result["route_counts"] == {"main": 3, "extended": 1, "candidate": 1, "evidence": 1, "excluded": 3}
    evidence = [record for _, record in jsonl(out / "evidence" / "records.jsonl")]
    assert [record["record"] for record in evidence] == rows
    assert evidence[3]["reason"] == "present_in_core_baseline"
    assert evidence[6]["reason"] == "exact_hostname_mismatch"
    assert all(record["reason"] == "common_crawl_corpus_excluded" for record in evidence[-2:])


def test_competition_export_candidate_pool_excludes_known_exact_hosts(tmp_path, inputs):
    from creeperman.competition_export import export

    base, audit, model, _, accepted, decisions, decision = inputs
    reviewed = decision("accepted.com", 1998)
    legacy = {key: reviewed[key] for key in ("hostname", "year", "authority", "validation_status")}
    historical_tld = {**legacy, "hostname": "historic.retiredexample"}
    accepted.write_bytes(canonical(legacy) + canonical(historical_tld))
    rows = [
        decision("accepted.com", 1998),
        decision("reviewed.com", 1999),
        {**decision("unproven.com", 1998), "evidence": {"year_evidence_for_target": False}},
        *({"hostname": name} for name in ("reviewed.com", "example.com", "accepted.com",
                                         "www.accepted.com", "www.accepted.com", "zeta.com")),
    ]
    decisions.write_bytes(b"".join(map(canonical, rows)))
    out = tmp_path / "export"
    result = export([decisions], base, audit, model, out, accepted=accepted)
    assert (out / "main" / "1998.txt").read_text() == ""
    assert (out / "main" / "1999.txt").read_text() == "reviewed.com\n"
    assert (out / "candidate" / "hostnames.txt").read_text() == "unproven.com\nwww.accepted.com\nzeta.com\n"
    assert len(list(jsonl(out / "candidate" / "records.jsonl"))) == 7
    assert result["by_year"]["1998"]["accepted_overlap_records"] == 1
    assert result["candidate_hostnames"] == {
        "listed": 3, "known_in_core_baseline": 1, "known_in_reviewed_input_or_accepted": 2,
    }


@pytest.mark.parametrize("patch", [
    {"authority": "different-baseline"},
    {"validation_status": "pending_review"},
    {"hostname": "WWW.invalid.com"},
    {"year": True},
])
def test_competition_export_rejects_invalid_accepted_membership(tmp_path, inputs, patch):
    from creeperman.competition_export import export

    base, audit, model, _, accepted, decisions, decision = inputs
    accepted.write_bytes(canonical({**decision("accepted.com", 1998), **patch}))
    out = tmp_path / "export"
    with pytest.raises(ValueError, match="invalid accepted record at line 1"):
        export([decisions], base, audit, model, out, accepted=accepted)
    assert not out.exists()
