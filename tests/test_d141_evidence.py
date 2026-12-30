"""Synthetic receipts only. Repairs must never pay a second marginal reward."""
from contextlib import closing
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time

import pytest

from creeperman import competition_export
from creeperman.core import canonical, jsonl, sha
from creeperman.source_settlement import Coordinator, _directory, reviewed_holds
from test_source_settlement import configured, deliver
from test_competition_export import reviewed_inputs


def _submit(c, version, *, missing=False, **changes):
    node = "fixture-proof-" + version
    ref = dict(sha256=hashlib.sha256(version.encode()).hexdigest(), bytes=len(version))
    decision = dict(hostname="new.com", year=1999, authority=c.binding["id"],
                    validation_status="verified_web_year", reviewer="fixture", reason="synthetic proof",
                    evidence_type="historical_directory", evidence_id=version, rule_version=c.rule_version,
                    record_locator="line:1", date_semantics="issue year", source_sha256=ref["sha256"],
                    source_ref=ref, source_url="https://directory.example.org/" + version)
    if not missing:
        decision["review_policy_sha256"] = c.review.policy_sha256
    decision.update(changes)
    directory = _directory(c.state / "receipts", version, [decision], c.binding, c.rule_version,
                           c.model, c._meta("published_sha256"))
    with c.f.db:
        c.f.policy.register(node, kind="artifact", family="synthetic_fixture")
    return c.f.policy.import_settlement(directory, c.model, node_id=node, scope_id=version, complete=True,
            learn_zero=False, cost={"requests": 1, "bytes": len(version), "wall_millis": 1})


def _audit(c, pointer):
    head = json.loads(pointer.read_bytes())
    return dict(station_checked=True, revision=head["revision"], ledger_sha256=head["sha256"],
                policy_sha256=c.review.policy_sha256, quarantine=[
                    dict(host="new.com", year=1999, reasons=["wrong date", "wrong line"],
                         record_sha256=sha(pointer.parent / head["ledger"]))])


def test_receipt_repair_is_historical_idempotent_and_recoverable(configured, tmp_path, monkeypatch):
    config, pointer, _ = configured
    with closing(Coordinator(config)) as c:
        bad = _submit(c, "first", missing=True)
        assert bad["new_count"] == 1
        old = c.publish_reviewed()
        assert reviewed_holds(c.f.db, context=c.review) == {("new.com", 1999)}
        assert _submit(c, "unbound", review_policy_sha256="d"*64)["new_count"] == 0
        assert _submit(c, "bad-ref", source_ref={"sha256": "d"*64})["new_count"] == 0
        assert c.publish_reviewed() is None
        good = _submit(c, "repair")
        assert good["new_count"] == 0 and Decimal(good["net_eed"]) == 0
        monkeypatch.setattr(c, "_publish_delta", lambda *a: (_ for _ in ()).throw(RuntimeError("power loss")))
        with pytest.raises(RuntimeError, match="power loss"):
            c.publish_reviewed()
        assert json.loads(pointer.read_bytes())["sha256"] == old["sha256"]
    with closing(Coordinator(config)) as c:
        new = json.loads(pointer.read_bytes())
        assert new["revision"] > old["revision"] and new["host_years"] == 1
        assert json.loads((pointer.parent / new["ledger"]).read_bytes())["evidence_id"] == "repair"
        assert reviewed_holds(c.f.db, context=c.review, revision=old["revision"]) == {("new.com", 1999)}
        assert reviewed_holds(c.f.db, context=c.review) == set()
        assert _submit(c, "repair")["idempotent"]
        assert _submit(c, "extra")["new_count"] == 0
        assert c.publish_reviewed() is None
        prior = c.f.db.execute("SELECT first_batch FROM discovery_seen").fetchone()
        assert prior[0] == bad["batch_id"]
        event, = c.f.db.execute("SELECT * FROM discovery_evidence_events")
        assert (event["batch_id"], event["previous_batch"], event["reason"]) == (
            good["batch_id"], bad["batch_id"], "review_policy_fingerprint_required")
        assert c.f.db.execute("SELECT sum(new_count) FROM discovery_batches").fetchone()[0] == 1
        changes = [json.loads(path.read_bytes()) for path in pointer.parent.glob("reviewed-delta-*.json")]
        change, = [x for x in changes if x["result_sha256"] == new["sha256"]]
        assert change["additions"] == change["retractions"] == []
        for snap in (old, new):
            target = tmp_path / ("history-%s.jsonl" % snap["revision"])
            c.export_reviewed_snapshot(snap["sha256"], target)
            assert sha(target) == snap["sha256"]


def test_explicit_hold_is_scoped_to_one_published_decision(configured):
    config, pointer, _ = configured
    with closing(Coordinator(config)) as c:
        _submit(c, "alpha")
        c.publish_reviewed()
        audit = _audit(c, pointer)
        for change in [dict(policy_sha256="d"*64), dict(revision=-1), dict(station_checked=False),
                       dict(quarantine=[dict(audit["quarantine"][0], record_sha256="d"*64)])]:
            with pytest.raises(ValueError, match="quarantine"):
                c.reconcile_reviewed(dict(audit, **change))
        assert c.reconcile_reviewed(audit) == 1 and c.reconcile_reviewed(audit) == 0
        assert c.publish_reviewed() is None and reviewed_holds(c.f.db) == {("new.com", 1999)}
        _, review, _ = deliver(config, "new-edition", [("new.com", 1999, 200)])
        assert review["stats"]["already_reviewed_keys"] == 1
        result = c.tick()
        assert not result["errors"] and result["receipts"][0]["new_count"] == 0
        assert reviewed_holds(c.f.db) == set()
        assert c.f.db.execute("SELECT count(*) FROM discovery_evidence_holds").fetchone()[0] == 1
        assert c.reconcile_reviewed(audit) == 0
        assert reviewed_holds(c.f.db) == set()
        assert c.reconcile_reviewed(_audit(c, pointer)) == 1
        assert c.publish_reviewed() is None and reviewed_holds(c.f.db) == {("new.com", 1999)}


def test_old_readonly_ledger_does_not_need_migration(tmp_path):
    path = tmp_path / "old.sqlite"
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("""CREATE TABLE discovery_seen(hostname,year,first_batch);
            INSERT INTO discovery_seen VALUES('new.com',1999,'first');
            INSERT INTO discovery_seen VALUES('no-record.org',1998,'lost');
            CREATE TABLE discovery_reviewed_records(hostname,year,batch_id,record);
            INSERT INTO discovery_reviewed_records VALUES('new.com',1999,'first','{}');""")
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)) as db:
        assert reviewed_holds(db) == {("new.com", 1999), ("no-record.org", 1998)}


def test_strict_export_rechecks_rule_reference_and_local_original(tmp_path):
    config, cfg, _, ledger = reviewed_inputs(tmp_path)
    base, audit, model = (Path(config[k]) for k in ("baseline", "audit", "model"))
    row = next(jsonl(ledger))[1]
    local = tmp_path / "changed-source"
    local.write_bytes(b"different")
    rows = [dict(row,rule_version="other"),dict(row,source_ref={"sha256":"d"*64}),
            dict(row,source_path=local.name),dict(row,source_path="missing-file")]
    ledger.write_bytes(b"".join(map(canonical, rows)))
    out = tmp_path / "strict"
    result = competition_export.export([ledger],base,audit,model,out,review_config=cfg)
    assert result["route_counts"] == {"candidate":4}
    assert [x["reason"] for _,x in jsonl(out/"candidate/records.jsonl")] == [
        "review_rule_version_mismatch", "original_reference_mismatch", "original_material_changed",
        "original_material_missing"]
    q = tmp_path / "quarantine.json"
    q.write_bytes(canonical(dict(ledger_sha256=sha(ledger),policy_sha256="d"*64,quarantine=[])))
    with pytest.raises(ValueError,match="quarantine review policy mismatch"):
        competition_export.export([ledger],base,audit,model,tmp_path/"wrong",review_config=cfg,quarantine_path=q)


def test_frozen_reconciliation_follows_replacement_and_keeps_first_hold(configured,tmp_path,monkeypatch):
    from creeperman import cdx
    from creeperman.d140 import annual_http
    from creeperman.d140.common import wire
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]/"scripts"/"d140"))
    from frozen_reconciliation import audit
    config, original, prior = configured
    state = tmp_path/"tree"
    root = state/"consumer/authority"
    root.mkdir(parents=True)
    pointer = root/original.name
    pointer.write_bytes(original.read_bytes())
    (root/prior.name).write_bytes(prior.read_bytes())
    config.update(reviewed_pointer=str(pointer),source_db=str(root/"ledger.sqlite"))
    (root.parent/"review.json").write_bytes(canonical(config["source_review"]))
    for item in ("model","audit"):
        (root/(item+".json")).write_bytes(Path(config[item]).read_bytes())
    annual = state/"annual"
    annual.mkdir()
    with closing(sqlite3.connect(annual/"followup.sqlite")) as queue:
        queue.execute("CREATE TABLE targets(explicit,attempts,priority)")
    with closing(Coordinator(config)) as c:
        pin = dict(data_kind=c.data_kind,authority=c.binding,rule_version=c.rule_version,
                   policy_sha256=c.review.policy_sha256)
        (root/"frozen.json").write_bytes(canonical(pin))
        with closing(sqlite3.connect(annual/"annual.sqlite")) as network, network:
            network.execute("CREATE TABLE identity(name,value)")
            network.execute("INSERT INTO identity VALUES('annual-network-v1',?)",
                (wire([c.data_kind,c.binding["id"],cdx.ENDPOINT,cdx.QUERY_SCOPE,annual_http.POLICY]),))
        first = _submit(c,"bad-scope",missing=True)
        head = c.publish_reviewed()
        station = dict(at=time.time(),credit_trace=[],excluded_published=[
            dict(host="new.com",year=1999,revision=head["revision"],batch=first["batch_id"],
                 source_sha256=hashlib.sha256(b"bad-scope").hexdigest(),reason="incorrect_scope")])
        report = audit(state,station=station)
        hold, = report["quarantine"]
        assert hold["reasons"] == ["incorrect_scope","review_policy_fingerprint_required"]
        assert hold["record_locator"] == "line:1" and hold["batch"] == first["batch_id"]
        assert c.reconcile_reviewed(report) == 1
        better = _submit(c,"independent")
        assert better["new_count"] == 0
        c.publish_reviewed()
        report = audit(state,station=dict(station,at=time.time()))
        assert report["quarantine"] == []
        link, = report["replaced_directory_holds"]
        assert link["current"]["batch"] == better["batch_id"]
        assert link["original"] == station["excluded_published"][0]
        (root.parent/"review.json").write_bytes(canonical(dict(config["source_review"],rules=[])))
        with pytest.raises(ValueError,match="different review authority"):
            audit(state)


def test_only_fenced_writer_applies_lagged_legacy_audit_once(configured,tmp_path,monkeypatch):
    config, original, prior = configured
    monkeypatch.chdir(tmp_path)
    root = tmp_path/"state/consumer"
    authority = root/"authority"
    authority.mkdir(parents=True)
    pointer = authority/original.name
    pointer.write_bytes(original.read_bytes())
    (authority/prior.name).write_bytes(prior.read_bytes())
    config.update(state=str(authority),source_db=str(authority/"ledger.sqlite"),reviewed_pointer=str(pointer))
    config["source_review"]["data_kind"] = config["source_settlement"]["data_kind"] = "recorded"
    station = tmp_path/"private/cloud/search-factory/frozen-audit.json"
    station.parent.mkdir(parents=True)
    with closing(Coordinator(config)) as c:
        frozen = authority/"frozen.json"
        frozen.write_bytes(canonical(dict(data_kind=c.data_kind,authority=c.binding,rule_version=c.rule_version,
                                           policy_sha256=c.review.policy_sha256)))
        _submit(c,"alpha")
        first = c.publish_reviewed()
        report = _audit(c,pointer)
        report["quarantine"][0].pop("record_sha256")
        _submit(c,"independent")
        for n in range(2):
            _submit(c,"new-"+str(n),hostname=f"other{n}.org")
            c.publish_reviewed()
        assert not (authority/("reviewed-"+first["sha256"]+".jsonl")).exists()
        station.write_bytes(canonical(report))
        assert c.publish_reviewed() is None and not c._meta("station_audit")
        (root/"WRITER").write_bytes(canonical(dict(freeze=sha(frozen))))
        station.write_bytes(canonical(dict(report,ledger_sha256="f"*64)))
        assert c.publish_reviewed() is None and c._meta("station_audit")["rejected"] == "ValueError"
        assert not c.f.db.execute("SELECT 1 FROM discovery_evidence_holds").fetchone()
        stamp = station.stat()
        station.write_bytes(canonical(report))
        assert station.stat().st_size == stamp.st_size
        os.utime(station, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
        from creeperman.source_settlement import audit_due
        assert audit_due(root)
        published = c.publish_reviewed()
        assert not audit_due(root)
        assert published["host_years"] == 3 and published["revision"] > first["revision"]
        assert c._meta("station_audit")["inserted"] == 1
        assert c.f.db.execute("SELECT evidence_id FROM discovery_evidence_events").fetchone()[0] == "independent"
        assert c.f.db.execute("SELECT sum(new_count) FROM discovery_batches").fetchone()[0] == 3
        monkeypatch.setattr(c,"reconcile_reviewed",lambda *_:pytest.fail("same audit replayed"))
        assert c.publish_reviewed() is None
        station.write_bytes(canonical(dict(report,at=time.time())))
        assert audit_due(root)
        assert c.publish_reviewed() is None and not audit_due(root)
        assert reviewed_holds(c.f.db) == set()


def test_directory_and_periodicals_follow_the_selected_proof_without_recrediting():
    from creeperman import discovery_policy
    from creeperman.d140 import directory_edition_flow, printed_schedule

    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(discovery_policy.DDL)
        key = (1999, "alpha.org")
        db.execute("INSERT INTO discovery_seen VALUES('alpha.org',1999,'original',0,'0.20')")

        def verify(covered):
            assert (key in directory_edition_flow.coverage(db)) is covered
            assert (key in printed_schedule._Published(db)) is covered
            assert db.execute("SELECT first_batch,weight FROM discovery_seen").fetchall()==[("original","0.20")]
        verify(True)
        db.execute("INSERT INTO discovery_evidence_holds VALUES('alpha.org',1999,'r1',1,'original','one','[]','a')")
        verify(False)
        db.execute("INSERT INTO discovery_evidence_events VALUES('alpha.org',1999,2,'next','two','original','one','restored','x')")
        verify(True)
        db.execute("INSERT INTO discovery_evidence_holds VALUES('alpha.org',1999,'r2',2,'next','two','[]','b')")
        verify(False)
        db.execute("INSERT INTO discovery_evidence_events VALUES('alpha.org',1999,3,'next','three','next','two','restored','x')")
        verify(True)


def test_changed_reasons_restoration_and_stale_audit(configured):
    config, pointer, _ = configured
    with closing(Coordinator(config)) as c:
        _submit(c, "original")
        original = c.publish_reviewed()
        db = c.f.db
        first = dict(_audit(c, pointer), at=1, program="a"*64, count=1)
        assert c.reconcile_reviewed(first) == 1
        old, = db.execute("SELECT report_sha256 FROM discovery_evidence_holds").fetchone()
        revision = original["revision"]
        _submit(c, "other", hostname="other.org")
        head = c.publish_reviewed()
        second = dict(first, at=2, revision=head["revision"], count=2, ledger_sha256=head["sha256"],
                      quarantine=[dict(first["quarantine"][0], reasons=["recheck scope"])])
        assert c.reconcile_reviewed(second) == 1
        row, = db.execute("SELECT * FROM discovery_evidence_holds")
        assert json.loads(row["reasons"]) == ["recheck scope"]
        key = ("new.com", 1999)
        assert not db.execute("SELECT 1 FROM discovery_covered WHERE hostname=? AND year=?", key).fetchone()
        # No disappearance, partial audit, stale program or different proof can restore a key.
        assert c.reconcile_reviewed(dict(second, at=3, quarantine=[])) == 0
        assert reviewed_holds(db) == {key}
        release = dict(host=key[0],year=key[1],record_sha256=row["record_sha256"], batch=row["batch_id"],
                       evidence_id=row["evidence_id"], previous_report_sha256=row["report_sha256"])
        good = dict(second, at=4, quarantine=[], released=[release], program="b"*64)
        for invalid in [dict(good,program=None), dict(good,released=[dict(release, previous_report_sha256=old)]),
                        dict(good, released=[dict(release, evidence_id="different")]), dict(good,count=1)]:
            with pytest.raises(ValueError,match="quarantine"):
                c.reconcile_reviewed(invalid)
        assert c.reconcile_reviewed(good) == 1 and c.reconcile_reviewed(good) == 0
        assert c.reconcile_reviewed(second) == 0
        assert reviewed_holds(db, revision=revision) == {key}
        assert reviewed_holds(db) == set()
        assert db.execute("SELECT count(*) FROM discovery_covered").fetchone()[0] == 2
        assert c.publish_reviewed() is None
        assert not db.execute("SELECT 1 FROM discovery_evidence_events").fetchone()
        assert db.execute("SELECT sum(new_count) FROM discovery_batches").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM discovery_evidence_changes").fetchone()[0] == 3


def test_coverage_follows_published_revision_during_interrupted_swap(configured, monkeypatch):
    config, pointer, _ = configured
    with closing(Coordinator(config)) as c:
        db = c.f.db
        _submit(c,"first")
        assert not db.execute("SELECT 1 FROM discovery_covered").fetchone()
        c.publish_reviewed()
        assert db.execute("SELECT 1 FROM discovery_covered").fetchone()
        assert c.reconcile_reviewed(_audit(c, pointer)) == 1
        _submit(c,"second")
        monkeypatch.setattr(c,"_publish_delta",lambda *a: (_ for _ in ()).throw(RuntimeError("interrupted")))
        with pytest.raises(RuntimeError,match="interrupted"):
            c.publish_reviewed()
        assert db.execute("SELECT 1 FROM discovery_evidence_events").fetchone()
        assert not db.execute("SELECT 1 FROM discovery_covered").fetchone()
    with closing(Coordinator(config)) as c:
        assert c.f.db.execute("SELECT 1 FROM discovery_covered").fetchone()


def test_idle_edition_drain_uses_the_existing_fence_and_coordinator(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from creeperman.d140 import edition_awards as awards
    events = []
    inbox = SimpleNamespace(root=tmp_path,path=tmp_path/"inbox.sqlite")
    with closing(sqlite3.connect(inbox.path)) as db:
        db.execute("CREATE TABLE settlement_round(id)")
    def poll():
        return awards.drain(inbox, {}, tmp_path/"unused", fence=lambda: events.append("fence"), limit=1)
    assert poll() is None and not events
    monkeypatch.setattr(awards, "audit_due", lambda root: True)
    monkeypatch.setattr(awards.local, "_configuration", lambda *_: {})
    monkeypatch.setattr(awards, "Coordinator", lambda _: SimpleNamespace(
        publish_reviewed=lambda: events.append("publish"), close=lambda: events.append("closed")))
    (tmp_path/"authority").mkdir()
    (tmp_path/"authority/frozen.json").write_bytes(b"{}")
    assert poll() is None and events == ["fence", "fence", "publish", "closed"]
    events.clear()
    with closing(sqlite3.connect(inbox.path)) as db, db:
        db.execute("INSERT INTO settlement_round VALUES(1)")
    assert poll() is None and events == ["fence"]
