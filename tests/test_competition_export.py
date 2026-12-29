"""The working export must retain the reviewer's dated hostname policy."""
import json
from pathlib import Path

import pytest

from creeperman import competition_export, source_review
from creeperman.cli import main
from creeperman.core import canonical, jsonl, sha
from test_settle_cumulative import inputs
from test_source_review import cdx, fixture_config, parsed, review, rule


HISTORICAL = {"tld": "retiredexample", "source_url": "https://custodian.example.org/tld-history",
              "reason": "synthetic documented historical delegation", "from_year": 1996, "through_year": 1999}


@pytest.fixture(autouse=True)
def isolated_review_context():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def reviewed_inputs(tmp_path):
    config = fixture_config(tmp_path)
    policy_dir = tmp_path / "policy"
    policy_dir.mkdir()
    tlds = policy_dir / "iana.txt"
    tlds.write_bytes(source_review.DEFAULT_TLDS.read_bytes())
    config["source_review"].update(
        rules=[rule()], historical_tlds=[HISTORICAL],
        tlds={"path": tlds.name, "sha256": sha(tlds),
              "source_url": "https://data.iana.org/TLD/tlds-alpha-by-domain.txt", "version": "2026120200"})
    config_path = policy_dir / "node.json"
    config_path.write_bytes(canonical(config))
    manifest, reviewed = review(parsed(tmp_path / "source", cdx("historic.retiredexample") + cdx("new.com")),
                                config_path)
    decisions = [row["decision"] for row in reviewed if row.get("decision")]
    assert {(row["hostname"], row["year"]) for row in decisions} == {
        ("historic.retiredexample", 1999), ("new.com", 1999)}
    ledger = tmp_path / "decisions.jsonl"
    ledger.write_bytes(b"".join(map(canonical, decisions)))
    return config, config_path, manifest, ledger


def test_reviewed_historical_tld_survives_cli_export_with_the_same_policy(tmp_path, capsys):
    config, config_path, review_manifest, ledger = reviewed_inputs(tmp_path)
    base, audit, model = (Path(config[key]) for key in ("baseline", "audit", "model"))
    default_out = tmp_path / "default"
    default = competition_export.export([ledger], base, audit, model, default_out)
    assert (default_out / "main" / "1999.txt").read_text() == "new.com\n"
    assert default["route_counts"] == {"excluded": 1, "main": 1}

    out = tmp_path / "configured"
    main(["competition-export", "--baseline", str(base), "--audit", str(audit), "--model", str(model),
          "--input", str(ledger), "--out", str(out), "--review-config", str(config_path)])
    result = json.loads(capsys.readouterr().out)
    assert (out / "main" / "1999.txt").read_text() == "historic.retiredexample\nnew.com\n"
    assert result["route_counts"] == {"main": 2}
    # Eligibility does not invent a weight for a TLD absent from the fixed model.
    assert result["by_year"]["1999"]["local_net_eed"] == "0.6321"
    assert result["authority"] == review_manifest["authority"]
    assert result["review_policy_sha256"] == review_manifest["policy_sha256"]
    assert result["review_config_sha256"] == sha(config_path)
    assert result["hostname_policy"] == {
        key: review_manifest["review_policy"][key] for key in ("tlds", "historical_tlds")}
    assert result["tld_snapshot_sha256"] == source_review.DEFAULT_TLDS_SHA256
    assert [row["record"] for _, row in jsonl(out / "evidence" / "records.jsonl")] == [
        row for _, row in jsonl(ledger)]


def test_derived_export_withholds_impossible_terminal_years_and_keeps_exact_rows(tmp_path, inputs):
    base, audit, model, _, _, ledger, decision = inputs
    rows = [decision("portal.eu",1999), decision("news.exchange",1996), decision("eu.example.com",1999)]
    ledger.write_bytes(b"".join(map(canonical,rows)))
    prior = sha(ledger)
    out = tmp_path / "chronology"
    result = competition_export.export([ledger],base,audit,model,out)
    assert result["route_counts"] == {"main":1,"candidate":2}
    assert (out / "main/1999.txt").read_text() == "eu.example.com\n"
    excluded = [r for _,r in jsonl(out / "candidate/records.jsonl")]
    assert {r["reason"] for r in excluded} == {"predates_tld_delegation"}
    assert [r["record"] for r in excluded] == rows[:2] and sha(ledger) == prior


def test_historical_policy_requires_dated_provenance_and_keeps_year_boundaries(tmp_path, inputs):
    base, audit, model, _, _, ledger, decision = inputs
    config = {"source_review": {"historical_tlds": [HISTORICAL,
        {key: value for key, value in {**HISTORICAL, "tld": "unsourcedexample"}.items() if key != "source_url"},
        {**HISTORICAL, "tld": "undatedexample", "from_year": "1996"},
        {**HISTORICAL, "tld": "unreasonedexample", "reason": ""}]}}
    cases = [("valid.retiredexample", 1999), ("early.retiredexample", 1995),
             ("expired.retiredexample", 2000), ("bad.unsourcedexample", 1999),
             ("bad.undatedexample", 1999), ("bad.unreasonedexample", 1999),
             ("bad.unknownexample", 1999), ("current.com", 1999)]
    policy_sha256 = source_review.review_policy_identity(config, cache=tmp_path / "policy-cache")["policy_sha256"]
    ledger.write_bytes(b"".join(canonical({**decision(host, year), "review_policy_sha256": policy_sha256})
                               for host, year in cases))
    out = tmp_path / "export"
    result = competition_export.export([ledger], base, audit, model, out, review_config=config)
    assert (out / "main" / "1999.txt").read_text() == "current.com\nvalid.retiredexample\n"
    assert result["route_counts"] == {"main": 2, "excluded": 6}
    assert result["hostname_policy"]["historical_tlds"] == [HISTORICAL]
    assert result["hostname_policy_diagnostics"].count("historical_tld_without_dated_provenance") == 3
    rejected = [row for _, row in jsonl(out / "evidence" / "records.jsonl") if row["lane"] == "excluded"]
    assert {row["reason"] for row in rejected} == {"unrecognized_terminal_tld"}


def test_explicit_policy_does_not_promote_reviewed_decisions_missing_their_fingerprint(tmp_path):
    config, config_path, _, ledger = reviewed_inputs(tmp_path)
    original = [row for _, row in jsonl(ledger)]
    unbound = [{key: value for key, value in row.items() if key != "review_policy_sha256"} for row in original]
    ledger.write_bytes(b"".join(map(canonical, unbound)))
    before = sha(ledger)
    base, audit, model = (Path(config[key]) for key in ("baseline", "audit", "model"))
    default_out = tmp_path / "default"
    default = competition_export.export([ledger], base, audit, model, default_out)
    assert default["route_counts"] == {"excluded": 1, "main": 1}
    assert (default_out / "main" / "1999.txt").read_text() == "new.com\n"

    out = tmp_path / "configured"
    result = competition_export.export([ledger], base, audit, model, out, review_config=config_path)
    assert result["route_counts"] == {"candidate": 2}
    assert (out / "main" / "1999.txt").read_text() == ""
    rows = [row for _, row in jsonl(out / "evidence" / "records.jsonl")]
    assert {row["reason"] for row in rows} == {"review_policy_fingerprint_required"}
    assert [row["record"] for row in rows] == unbound
    assert [row["record"]["evidence_id"] for row in rows] == [row["evidence_id"] for row in original]
    assert sha(ledger) == before


@pytest.mark.parametrize("changed_section", ["historical_tlds", "rules"])
def test_a_different_review_policy_does_not_relabel_existing_decisions(tmp_path, changed_section):
    config, config_path, _, ledger = reviewed_inputs(tmp_path)
    changed = json.loads(config_path.read_bytes())
    changed["source_review"][changed_section][0]["reason"] = "a different synthetic policy"
    config_path.write_bytes(canonical(changed))
    out = tmp_path / "export"
    result = competition_export.export([ledger], *(Path(config[key]) for key in ("baseline", "audit", "model")),
                                       out, review_config=config_path)
    assert result["route_counts"] == {"candidate": 2}
    assert (out / "main" / "1999.txt").read_text() == ""
    assert {row["reason"] for _, row in jsonl(out / "evidence" / "records.jsonl")} == {"review_policy_mismatch"}


@pytest.mark.parametrize("problem", ["mismatch", "unavailable"])
def test_review_config_must_not_bind_a_different_or_unavailable_authority(tmp_path, problem):
    config, config_path, _, ledger = reviewed_inputs(tmp_path)
    changed = json.loads(config_path.read_bytes())
    foreign_audit = tmp_path / "other-audit.json"
    if problem == "mismatch":
        contents = json.loads(Path(config["audit"]).read_bytes())
        contents["baseline"] = "another-synthetic-baseline"
        foreign_audit.write_bytes(canonical(contents))
    changed["audit"] = str(foreign_audit)
    config_path.write_bytes(canonical(changed))
    out = tmp_path / "export"
    with pytest.raises(ValueError, match="review config authority " + problem):
        competition_export.export([ledger], *(Path(config[key]) for key in ("baseline", "audit", "model")),
                                  out, review_config=config_path)
    assert not out.exists()


@pytest.mark.parametrize("problem", ["wrong_digest", "missing_source"])
def test_unverified_iana_snapshot_cannot_replace_the_review_policy(tmp_path, inputs, problem):
    base, audit, model, _, _, ledger, decision = inputs
    ledger.write_bytes(canonical(decision("new.com", 1999)))
    snapshot = tmp_path / "unverified-tlds.txt"
    snapshot.write_text("COM\n", encoding="ascii")
    policy = {"path": str(snapshot), "sha256": sha(snapshot),
              "source_url": "https://data.iana.org/TLD/tlds-alpha-by-domain.txt"}
    if problem == "wrong_digest":
        policy["sha256"] = "0" * 64
    else:
        del policy["source_url"]
    out = tmp_path / "export"
    with pytest.raises(ValueError, match="hostname review policy unavailable"):
        competition_export.export([ledger], base, audit, model, out, review_config={"source_review": {"tlds": policy}})
    assert not out.exists()


@pytest.mark.parametrize("changed_asset", ["config", "snapshot"])
def test_changed_review_assets_prevent_export_publication(tmp_path, monkeypatch, changed_asset):
    config, config_path, _, ledger = reviewed_inputs(tmp_path)
    original = competition_export._classify

    def classify(*args, **kwargs):
        result = original(*args, **kwargs)
        if changed_asset == "config":
            config_path.write_bytes(config_path.read_bytes() + b"\n")
        else:
            snapshot = config_path.parent / "iana.txt"
            snapshot.write_bytes(snapshot.read_bytes() + b"# changed\n")
        return result

    monkeypatch.setattr(competition_export, "_classify", classify)
    out = tmp_path / "export"
    with pytest.raises(ValueError, match="review policy changed during export"):
        competition_export.export([ledger], *(Path(config[key]) for key in ("baseline", "audit", "model")),
                                  out, review_config=config_path)
    assert not out.exists()
