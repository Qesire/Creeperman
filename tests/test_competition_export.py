"""The working export must retain the reviewer's dated hostname policy."""
import json
from pathlib import Path
import sqlite3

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


@pytest.fixture
def retained_replay(tmp_path, inputs, monkeypatch):
    """Produce actual immutable job/input/result/manifest objects with an offline collector."""
    from creeperman import catalog
    from creeperman.execute import execute
    from creeperman.online import ArchiveCollector
    from creeperman.online_plans import publish
    from creeperman.store import Store
    base, audit, model, _, _, ledger, decision = inputs
    authority = decision("new.com", 1999)["authority"]
    store = Store(str(tmp_path / "store"))
    db = tmp_path / "catalog.sqlite"
    collector = ArchiveCollector(tmp_path / "archive.sqlite", 3, "OfflineFixture", "ia")
    target = dict(hostname="new.com", original="http://new.com/page.htm", timestamp="19990101000000")

    def fetch(url, params):
        return dict(state="received", requests=1, http_status=200, truncated=False, requested_url=url,
                    headers={"memento-datetime":"Fri, 01 Jan 1999 00:00:00 GMT",
                             "link":'<http://new.com/page.htm>; rel="original"',
                             "content-type":"text/html"}), b"<title>Fixture test page</title>"

    monkeypatch.setattr(collector, "fetch", fetch)
    ref = execute(store, publish(store,"ia","replay",[target],authority,"fixture"), "ia", collector)
    catalog.ingest(store, db, [ref])
    pending = tmp_path / "pending.jsonl"
    catalog.review_export(db, pending, authority)
    (_, row), = jsonl(pending)
    row.update(evidence_type="archive_replay", reviewer="fixture", evidence_id="fixture-witness",
               rule_version="fixture", reason="synthetic replay", validation_status="verified_web_year")
    ledger.write_bytes(canonical(row))
    return base, audit, model, ledger, db, store, row, ref


def test_replay_export_requires_originals_and_keeps_verified_catalog_read_only(tmp_path, retained_replay, capsys):
    base, audit, model, ledger, db, store, row, ref = retained_replay
    before = sha(db), sha(ledger)
    for n, extra in enumerate(({}, dict(db_path=db), dict(store=store),
                               dict(db_path=db, store=tmp_path/"missing"))):
        out = tmp_path / f"unverified-{n}"
        report = competition_export.export([ledger],base,audit,model,out,**extra)
        assert report["route_counts"] == {"candidate":1}
        assert next(jsonl(out/"candidate/records.jsonl"))[1]["reason"] == "archive_replay_assets_required"
    assert not (tmp_path/"missing").exists()
    out = tmp_path / "verified"
    main(["competition-export","--input",str(ledger),"--baseline",str(base),"--audit",str(audit),
          "--model",str(model),"--db",str(db),"--store",store.root,"--out",str(out)])
    assert json.loads(capsys.readouterr().out)["route_counts"] == {"main":1}
    assert (out/"main/1999.txt").read_text() == "new.com\n"
    assert (sha(db),sha(ledger)) == before


@pytest.mark.parametrize("change", [
    {"manifest_hash":"fake"}, {"manifest_hash":"0"*64}, {"ordinal":0}, {"ordinal":True},
    {"ordinal":2}, {"ordinal":"1"}, {"ordinal":2**63}, {"year":2000},
    {"hostname":"www.new.com","original_url":"http://www.new.com/page.htm"},
    {"original_url":"http://new.com/other.htm"}, {"timestamp":"19991231000000"},
    {"provider":"arquivo"}, {"response_ref":{"bytes":0,"sha256":"a"*64}},
    {"review_evidence_type":"historical_graph"}, {"archive_filename":"AWP-Roteiro-20090510220431-00003.arc.gz"},
    {"job_id":"different"}, {"job_ref":{"sha256":"c"*64,"bytes":30}}, {"source_pointer":{"item":"changed"}},
    {"evidence_id":{"forged":"id"}}, {"evidence_id":True}, {"reviewer":" "},
])
def test_replay_cannot_borrow_another_decision_identity(tmp_path, retained_replay, change):
    base, audit, model, ledger, db, store, row, _ = retained_replay
    ledger.write_bytes(canonical({**row, **change}))
    out = tmp_path / "unbound"
    report = competition_export.export([ledger],base,audit,model,out,db_path=db,store=store)
    assert report["route_counts"] == {"candidate":1}
    assert (out/"main/1999.txt").read_text() == ""
    assert next(jsonl(out/"candidate/records.jsonl"))[1]["record"] == {**row, **change}


@pytest.mark.parametrize("asset", ["manifest","job","input","result","body","catalog_record","catalog_manifest"])
def test_replay_rejects_changed_catalog_or_immutable_objects(tmp_path, retained_replay, asset):
    base, audit, model, ledger, db, store, row, ref = retained_replay
    manifest = store.get_json(ref)
    refs = {"manifest":ref, "job":manifest["job_ref"], "input":store.get_json(manifest["job_ref"])["input"],
            "result":manifest["result"], "body":row["response_ref"]}
    if asset in refs:
        path = store.path / store.key(refs[asset])
        raw = path.read_bytes()
        path.write_bytes(b"!" + raw[1:])  # Same length, different content.
    else:
        with sqlite3.connect(db) as writable:
            if asset=="catalog_record":
                writable.execute("UPDATE results SET record=json_set(record,'$.record_line',2)")
            else:
                writable.execute("UPDATE manifests SET manifest=json_set(manifest,'$.job_id','other')")
        writable.close()
    out = tmp_path/"damaged"
    report = competition_export.export([ledger],base,audit,model,out,db_path=db,store=store)
    assert report["route_counts"] == {"candidate":1}


@pytest.mark.parametrize("field", ["request_input","memento-datetime","link","requested_url","state","record_line"])
def test_even_matching_new_catalog_and_store_must_bind_the_actual_replay(tmp_path, retained_replay, field):
    base, audit, model, ledger, db, store, row, ref = retained_replay
    manifest = store.get_json(ref)
    result = store.get_json(manifest["result"])
    if field == "request_input":
        result[field]["original"] = "http://new.com/other.htm"
    elif field in {"link","memento-datetime"}:
        result["headers"][field] = ('<http://new.com/unrelated.htm>; rel="original"'
                                     if field=="link" else "Sat, 02 Jan 1999 00:00:00 GMT")
    else:
        result[field] = {"requested_url":"http://new.com/", "state":"cached_payload_discovery",
                         "record_line":True}[field]
    manifest["result"] = store.put_json(result)
    key = store.put_json(manifest)["sha256"]
    with sqlite3.connect(db) as writable:
        writable.execute("UPDATE manifests SET hash=?,manifest=?", (key,canonical(manifest).decode()))
        writable.execute("UPDATE results SET manifest_hash=?,record=?", (key,canonical(result).decode()))
    writable.close()
    ledger.write_bytes(canonical({**row, "manifest_hash":key}))
    out = tmp_path/"untrusted"
    report = competition_export.export([ledger],base,audit,model,out,db_path=db,store=store)
    assert report["route_counts"] == {"candidate":1}


def test_frozen_quarantine_is_bound_to_one_ledger_and_exact_host_year(tmp_path, inputs, capsys):
    base, audit, model, _, _, ledger, decision = inputs
    rows = [decision("new.com",1999), decision("www.new.com",1999), decision("new.com",1998)]
    ledger.write_bytes(b"".join(map(canonical, rows)))
    held = tmp_path / "holds.json"
    held.write_bytes(canonical(dict(ledger_sha256=sha(ledger),quarantine=[
        dict(host="new.com",year=1999,reasons=["date_scope"]),
        dict(host="new.com",year=1999,reasons=["date_scope","original_mismatch"])])))
    out = tmp_path / "frozen"
    main(["competition-export","--input",str(ledger),"--baseline",str(base),"--audit",str(audit),
          "--model",str(model),"--out",str(out),"--quarantine",str(held)])
    report = json.loads(capsys.readouterr().out)
    assert report["quarantine_sha256"] == sha(held) and report["quarantine_keys"] == 1
    assert report["route_counts"] == {"candidate":1,"main":2}
    assert (out/"main/1999.txt").read_text() == "www.new.com\n"
    assert (out/"main/1998.txt").read_text() == "new.com\n"
    record = next(jsonl(out/"candidate/records.jsonl"))[1]
    assert record["quarantine_reasons"] == ["date_scope","original_mismatch"]
    assert record["record"] == rows[0] and record["reason"] == "frozen_reconciliation_quarantine"
    extra = tmp_path/"extra.jsonl"
    extra.write_bytes(canonical(rows[1]))
    for files in ([extra],[ledger,extra]):
        with pytest.raises(ValueError,match="quarantine ledger mismatch"):
            competition_export.export(files,base,audit,model,tmp_path/"stale",quarantine_path=held)
        assert not (tmp_path/"stale").exists()


def test_quarantine_cannot_change_during_publication(tmp_path, inputs, monkeypatch):
    base, audit, model, _, _, ledger, decision = inputs
    ledger.write_bytes(canonical(decision("new.com",1999)))
    held = tmp_path/"holds.json"
    held.write_bytes(canonical(dict(ledger_sha256=sha(ledger),quarantine=[])))
    classify = competition_export._classify
    def change(*args, **kwargs):
        held.write_bytes(held.read_bytes()+b"\n")
        return classify(*args, **kwargs)
    monkeypatch.setattr(competition_export, "_classify", change)
    with pytest.raises(ValueError,match="quarantine report changed"):
        competition_export.export([ledger],base,audit,model,tmp_path/"stale",quarantine_path=held)
    assert not (tmp_path/"stale").exists()
