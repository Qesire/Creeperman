"""Exercise single-writer publication and interruption independently of HTTP delivery."""
import sqlite3
import time
from copy import deepcopy
from decimal import Decimal

import pytest

from creeperman.d140 import cloud, edition_awards as ed, edition_rollout as rollout, operations, rpc_writer
from creeperman.d140.common import decode, save
from test_d140_edition_awards import sample, request
from test_d140_local import current
from test_d140_periodical_v2 import Documents, _submit_v1, witness


def test_invalid_neighbor_and_duplicate_evidence_do_not_block_group(tmp_path, monkeypatch):
    inbox, cfg, base = sample(tmp_path)
    valid = request(tmp_path, base)
    second = deepcopy(base)
    second["trial"] = "T2"
    second["spec"]["id"] += "-different"
    other = request(tmp_path, second)
    bad = request(tmp_path, dict(base, version="0"*64))
    publications = []
    previous = ed.Coordinator.publish_reviewed

    def capture(c, **kw):
        publications.append(c)
        return previous(c, **kw)
    monkeypatch.setattr(ed.Coordinator, "publish_reviewed", capture)
    rv = ed.drain(inbox, cfg, valid.parent, fence=lambda: None, limit=8)
    assert rv["directory"] == 2 and rv["net"] == 1 and Decimal(rv["eed"]) > 0
    assert rv["trial"] == ["T2", "T6"] and len(publications) == 1
    assert rv["held_edition"] == bad.stem and (tmp_path/"edition-held"/bad.name).exists()
    for p in valid, other:
        assert decode((ed.paths(inbox)/p.stem/"settled.json").read_bytes())["reviewed"] == rv["reviewed"]
    assert not ed.drain(inbox, cfg, valid.parent, fence=lambda: None, limit=8)
    assert set(current(inbox.root)) == {("new.com", 1999)}


def test_restart_after_import_before_publication_keeps_history_and_no_second_gain(tmp_path, monkeypatch):
    inbox, cfg, plan = sample(tmp_path)
    path = request(tmp_path, plan)
    original = ed.Coordinator.publish_reviewed

    def stop(c, **kwargs):
        raise InterruptedError

    monkeypatch.setattr(ed.Coordinator, "publish_reviewed", stop)
    with pytest.raises(InterruptedError):
        ed.drain(inbox, cfg, path.parent, fence=lambda: None, limit=2)
    assert not (tmp_path/"edition-held").exists()
    monkeypatch.setattr(ed.Coordinator, "publish_reviewed", original)
    report = ed.drain(inbox, cfg, path.parent, fence=lambda: None, limit=2)
    assert report["net"] == 0 and Decimal(report["eed"]) == 0
    audit = operations.period(inbox.root, time.time() + 1)
    assert audit["directory_keys"] == audit["keys"] == 1 and Decimal(audit["gain"]) > 0
    # Defensive cross-path dedup by settlement id. Same receipt must not inflate the total.
    with sqlite3.connect(inbox.root/"authority/ledger.sqlite") as db:
        db.execute("CREATE TABLE d140_custodian_credit AS SELECT * FROM d140_edition_credit")
    after = operations.period(inbox.root, time.time() + 1)
    assert after["gain"] == audit["gain"] and after["custodian_keys"] == 0
    assert after["custodian_reviews"] == after["directory_reviews"] == 1


def test_ownership_loss_is_not_a_malformed_proposal(tmp_path):
    inbox, cfg, plan = sample(tmp_path)
    path = request(tmp_path, plan)

    def lose_owner():
        raise ValueError("lost machine")

    with pytest.raises(ValueError, match="lost machine"):
        ed.drain(inbox, cfg, path.parent, fence=lose_owner, limit=2)
    assert not (tmp_path/"edition-held").exists()
    assert not current(inbox.root)


def test_controller_keeps_every_lane_and_exact_eed():
    record = dict(state="idle", batches=12, net=0, eed="0")
    for key in ("directory", "custodian", "annual"):
        cloud.Controller._merge(record, dict(state="consumed", net=2, eed=".1001", **{key: 1}))
    cloud.Controller._merge(record, dict(state="idle", held_custodian="x", net=0, eed="0"))
    assert record == dict(state="consumed", batches=12, net=6, eed="0.3003",
                          directory=1, custodian=1, annual=1, held_custodian="x")


def test_upgrades_continue_after_lost_progress_file_without_resurrection(tmp_path, monkeypatch):
    fleet = Documents(tmp_path)
    for src in ("first-1999", "second-1999", "third-1999"):
        _submit_v1(fleet, witness(tmp_path, item=src), monkeypatch)
    progress = tmp_path/"ops"/"progress.json"

    def run(apply):
        return rollout.rollout(fleet.central, limit=1, apply=apply, retained_ids=["first-1999"], journal=progress)

    preview = run(False)
    assert preview["counts"]["eligible"] == 2 and preview["counts"]["skipped_retained"] == 1
    with monkeypatch.context() as ctx:
        def fail(p, value, **kwargs):
            if value["counts"]["replaced"]:
                raise InterruptedError
            save(p, value, **kwargs)
        ctx.setattr(rollout, "save", fail)
        with pytest.raises(InterruptedError):
            run(True)
    done = run(True)
    assert done["counts"]["replaced"] == 1 and done["finished"]
    assert decode(progress.read_bytes()) == done
    assert run(True)["counts"]["replaced"] == 0


@pytest.mark.parametrize("code", [sqlite3.SQLITE_BUSY, sqlite3.SQLITE_BUSY | 256])
def test_retry_is_limited_to_opening_an_unstarted_group(code):
    calls = []

    class DB:
        in_transaction = False
        def execute(self, sql):
            calls.append(sql)
            if len(calls) == 1:
                exc = sqlite3.OperationalError("busy")
                exc.sqlite_errorcode = code
                raise exc

    rpc_writer._begin(DB())
    assert calls == ["BEGIN IMMEDIATE", "BEGIN IMMEDIATE"]


@pytest.mark.parametrize("failure,active,expected", [(sqlite3.SQLITE_FULL, False, 1), (sqlite3.SQLITE_BUSY, True, 1),
                                                       (sqlite3.SQLITE_BUSY, False, 2)])
def test_wrong_errors_never_reexecute_and_busy_is_bounded(failure, active, expected):
    class DB:
        hits = 0
        in_transaction = active
        def execute(self, sql):
            self.hits += 1
            exc = sqlite3.OperationalError("refuse")
            exc.sqlite_errorcode = failure
            raise exc
    db = DB()
    with pytest.raises(sqlite3.OperationalError):
        rpc_writer._begin(db)
    assert db.hits == expected
