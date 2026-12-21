"""Operator-only publication tests against the actual D140 coordinator."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import closing
from copy import deepcopy
from decimal import Decimal

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import catalog_copies, checkpoint, custodian_awards as ca, local
from creeperman.d140.common import Limits, MIB, decode, fingerprint, save, sha, wire
from creeperman.d140.inbox import Inbox
from d140_support import KIND, cdx
from test_d140_cloud import setup_controller
from test_d140_custodian_rules import CATALOGUE, CMU, DRUM, EDGE, ITEM, PWA, archive, packed
from test_d140_local import current, receive, start

JISC = "https://data.bl.uk/ukwa.ds.2/host-linkage/graph.tsv"
GRAPH = b"1999|alpha.com|www.beta.org\t3\n"


def fence():
    pass


def acquired(data, url=CATALOGUE):
    return dict(url=url, http=200, bytes=len(data), sha256=hashlib.sha256(data).hexdigest())


def pair(page=ITEM):
    tep = "/tep/12"
    lookup = wire({"url": catalog_copies.catalogue(tep), "archived_snapshots": {
        "closest": {"available": True, "status": "200", "url": CATALOGUE.replace("id_/", "/"),
                    "timestamp": "20111202110112"}}})

    def modern(url, data, marker):
        return {**acquired(data, url), "code": 200, "state": "received", "id": marker * 32,
                "scope": fingerprint([catalog_copies.VER, tep, url]), "tep": tep, "at": 123.0,
                "cost": {"requests": 1, "bytes": len(data), "elapsed_ms": 15, "unknown": False}}

    return modern(CATALOGUE, page, "b"), (modern(catalog_copies.availability(tep), lookup, "a"), lookup)


def catalogue(box, cfg, page=ITEM, *, reviewer="authority reviewer", wanted=None):
    receipt, lookup = pair(page)
    plan = ca.propose(box, cfg, profile="pandora", original=page, receipt=receipt, reviewer=reviewer,
                      wanted=wanted, lookup=lookup)
    return plan, receipt


def enqueue(box, cfg, plan, receipt, **kwargs):
    return ca.approve(box, cfg, plan, expected=fingerprint(plan), receipt=receipt, fence=fence, **kwargs)


def settled(box, plan):
    return decode((ca.paths(box) / "settled" / (fingerprint(plan) + ".json")).read_bytes())


def drain(box, cfg):
    return ca.drain(box, cfg, fence=fence)


def test_direct_preview_recheck_b_and_prior_and_recommission(tmp_path):
    _, cfg, box = start(tmp_path, cold=False, records=5, prior=[("prior.com", 1999)])
    page = ITEM + ITEM.replace(b"Site.com", b"prior.com") + ITEM.replace(b"Site.com", b"same.org") + ITEM
    plan, receipt = catalogue(box, cfg, page)
    assert plan == catalogue(box, cfg, page)[0]
    preview = ca.preview(box, cfg, plan)
    assert (preview["qualified"], preview["baseline"], preview["current_a"], preview["prospective_keys"]) == (3, 1, 1, 1)
    assert Decimal(preview["estimated_eed"]) == Decimal("0.6321")
    assert not (box.root / "authority/ledger.sqlite").exists() and not ca.paths(box).exists()
    assert enqueue(box, cfg, plan, receipt)["state"] == "queued"
    assert enqueue(box, cfg, plan, receipt)["state"] == "queued"
    assert set(current(box.root)) == {("prior.com", 1999)}
    status = drain(box, cfg)
    assert status["custodian"] == status["net"] == 1 and status["profile"] == "pandora"
    assert Decimal(status["eed"]) == Decimal("0.6321")
    assert ca.preview(box, cfg, plan)["prospective_keys"] == 0
    assert not drain(box, cfg) and enqueue(box, cfg, plan, receipt)["state"] == "settled"
    row = current(box.root)["site.com", 1999]
    assert row["original_url"] == "http://Site.com/news"
    assert row["evidence"]["witness"]["custody_time"] == "20111202110112"
    assert row["source_sha256"] == receipt["sha256"] and row["verification_receipt"]["id"] == receipt["id"]
    approved = box.root / row["custodian_review"]["original"]
    assert decode(approved.read_bytes()) == plan
    assert row["evidence_id"] in settled(box, plan)["evidence_ids"]
    other, receipt = catalogue(box, cfg, page, reviewer="second independent review")
    enqueue(box, cfg, other, receipt)
    assert drain(box, cfg)["net"] == 0
    assert set(current(box.root)) == {("prior.com", 1999), ("site.com", 1999)}
    with closing(sqlite3.connect(box.root / "authority/ledger.sqlite")) as db:
        assert db.execute("SELECT count(*) FROM d140_custodian_credit").fetchone()[0] == 2
        assert db.execute("""SELECT sum(b.new_count) FROM d140_custodian_credit d
                             JOIN discovery_batches b ON d.batch_id=b.id""").fetchone()[0] == 1


def test_compilation_binds_source_location_observation_recipe_and_private_approval(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    plan, receipt = catalogue(box, cfg)
    original = deepcopy(plan)
    for key, value in (("authority", "wrong"), ("freeze", "0"*64), ("policy", "0"*64),
                       ("rule_version", "wrong"), ("recipe", "other"), ("kind", "recorded"),
                       ("entries.0.hostname", "other.com"), ("entries.0.year", 2001), ("entries.0.line", 99),
                       ("entries.0.decision_sha256", "1"*64), ("task.source_url", "https://example.com"),
                       ("task.input.sha256", "2"*64), ("task.origin_family", "new-family"),
                       ("material.lookup.receipt.id", "b"*32), ("material.lookup.response", "YmFk"),
                       ("material.body", "ZmFrZQ=="), ("receipt.sha256", "3"*64), ("receipt.scope", "4"*64)):
        altered = deepcopy(plan)
        bits = key.split(".")
        node = altered
        for bit in bits[:-1]:
            node = node[int(bit)] if bit.isdigit() else node[bit]
        node[bits[-1]] = value
        with pytest.raises(ValueError):
            ca.preview(box, cfg, altered)
    assert original == plan
    with pytest.raises(ValueError):
        ca.approve(box, cfg, plan, expected="0"*64, receipt=receipt, fence=fence)
    with pytest.raises(ValueError):
        enqueue(box, cfg, plan, {**receipt, "http": 403})
    with pytest.raises(ValueError):
        ca.approve(box, cfg, plan, expected=fingerprint(plan), receipt=receipt,
                   fence=lambda: (_ for _ in ()).throw(ValueError("fenced")))
    foreign = tmp_path / "worker" / (fingerprint(plan) + ".json")
    save(foreign, plan)
    with pytest.raises(ValueError, match="private"):
        ca.settle(box, cfg, foreign, fence=fence)
    assert not ca.next_request(box) and not current(box.root)


def test_queued_proof_is_checked_against_latest_authority(tmp_path):
    fleet, cfg, box = start(tmp_path, cold=False)
    plan, receipt = catalogue(box, cfg)
    assert enqueue(box, cfg, plan, receipt)["prospective_keys"] == 1
    receive(fleet, box, cdx("site.com"))
    local.consume(box, cfg, processes=1)
    assert ("site.com", 1999) in current(box.root)
    assert drain(box, cfg)["net"] == 0
    assert settled(box, plan)["new_count"] == 0


def test_drum_attestation_binds_partial_member_and_two_roles(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    source, data = archive(tmp_path, EDGE * 6, cut=2 * len(EDGE) + 13)
    receipt = {**acquired(data, DRUM), "http": 206}
    wanted = {("alpha.com", 1997), ("www.beta.com", 1997)}
    proof, cert = ca.extract_drum(source, receipt, wanted, limits=box.limits)
    assert len(proof["rows"]) == 1
    plan = ca.propose(box, cfg, profile="drum", original=proof, certificate=cert,
                      reviewer="graph operator", receipt=receipt)
    for name, value in (("offset", 5), ("line", 100), ("roles", ["target"]), ("sha256", "5"*64)):
        altered = deepcopy(plan)
        altered["material"]["extract"]["rows"][0][name] = value
        with pytest.raises(ValueError):
            ca.preview(box, cfg, altered)
    with pytest.raises(ValueError):
        enqueue(box, cfg, plan, receipt)
    with pytest.raises(ValueError):
        enqueue(box, cfg, plan, receipt, certificate={**cert, "proof_sha256": "1"*64})
    enqueue(box, cfg, plan, receipt, certificate=cert)
    source.unlink()  # The controller retains only the selected proof, never the full volume.
    assert drain(box, cfg)["net"] == 2
    records = current(box.root)
    assert set(records) == wanted
    assert {r["evidence"]["graph_role"] for r in records.values()} == {"source", "target"}
    for r in records.values():
        w = r["evidence"]["witness"]
        assert w["member_partial"] and w["capture_yyyymmdd"] == "19970228"
        assert r["source_sha256"] == receipt["sha256"] and r["original_url"] is None
        assert r["evidence_type"] == "historical_graph"


def test_jisc_roles_pause_isolation_and_invalid_input(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    broken, receipt = catalogue(box, cfg)
    enqueue(box, cfg, broken, receipt)
    path = ca.paths(box) / "approved" / (fingerprint(broken) + ".json")
    save(path, {**broken, "reviewer": "tampered"}, replace=True)
    graph = ca.propose(box, cfg, profile="jisc", original=GRAPH, receipt=acquired(GRAPH, JISC), reviewer="operator")
    enqueue(box, cfg, graph, acquired(GRAPH, JISC))
    ca.set_enabled(box, False, fence=fence)
    assert not drain(box, cfg) and not current(box.root)
    ca.set_enabled(box, True, fence=fence, profile="pandora")
    blocked = drain(box, cfg)
    assert blocked["held_custodian"] == fingerprint(broken)
    assert not drain(box, cfg)
    assert (ca.paths(box) / "held" / path.name).is_file()
    ca.set_enabled(box, True, fence=fence)
    assert drain(box, cfg)["net"] == 2
    records = current(box.root)
    assert set(records) == {("alpha.com", 1999), ("www.beta.org", 1999)}
    assert records["www.beta.org", 1999]["evidence"]["graph_role"] == "target"
    assert records["alpha.com", 1999]["evidence"]["link_count"] == 3
    assert not drain(box, cfg)


def test_webkb_and_arquivo_distinct_date_authorities(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    body = (b"Date: Sun, 15 Dec 1996 05:12:00 GMT\r\nLast-Modified: Tue, 01 Jun 1999 00:00:00 GMT\r\n"
            b'Content-Type: text/html\r\n\r\n<a href="http://other.com/">unrelated</a>')
    archive_data = packed([("webkb/misc/http:^^Site.com^abc", body)])
    csv = (b"id14index5,http://www.exact.com/,1998-05-19 09:00:00\n"
           b"id15index1,http://not-certified.org/,1996-10-13 01:23:45\n")
    for profile, data, url in (("webkb", archive_data, CMU), ("arquivo", csv, PWA)):
        receipt = acquired(data, url)
        plan = ca.propose(box, cfg, profile=profile, original=data, receipt=receipt,
                          reviewer="operator", capture_indexes={5: "Synthetic version clock reference"})
        assert len(plan["entries"]) == 1
        enqueue(box, cfg, plan, receipt)
        assert drain(box, cfg)["net"] == 1
    assert set(current(box.root)) == {("site.com", 1996), ("www.exact.com", 1998)}


@pytest.mark.parametrize("failure", ["after_import", "after_publish"])
def test_resume_interrupted_commit_and_never_increment_twice(tmp_path, monkeypatch, failure):
    _, cfg, box = start(tmp_path, cold=False)
    plan, receipt = catalogue(box, cfg)
    enqueue(box, cfg, plan, receipt)
    with monkeypatch.context() as patch:
        if failure == "after_import":
            real = ca._award

            def stop(*args):
                real(*args)
                raise InterruptedError
            patch.setattr(ca, "_award", stop)
        else:
            real = ca.save

            def stop(file, *args, **kwargs):
                if file.parent.name == "settled":
                    raise InterruptedError
                real(file, *args, **kwargs)
            patch.setattr(ca, "save", stop)
        with pytest.raises(InterruptedError):
            drain(box, cfg)
    assert ca.next_request(box)
    status = drain(box, cfg)
    assert status["net"] == 0 and Decimal(status["eed"]) == 0
    assert settled(box, plan)["new_count"] == 1 and settled(box, plan)["idempotent"]
    assert not drain(box, cfg)
    assert set(current(box.root)) == {("site.com", 1999)}


def test_backup_restore_pending_and_published_with_original_proof(tmp_path):
    _, cfg, box = start(tmp_path, cold=False)
    local.consume(box, cfg, processes=1)
    plan, receipt = catalogue(box, cfg)
    enqueue(box, cfg, plan, receipt)
    backup = tmp_path / "backup"
    first = checkpoint.capture(box.root, backup, cfg["source_review"])
    restore = tmp_path / "resume"
    checkpoint.restore(backup, first["sha256"], restore)
    copy = Inbox(restore, "pc", KIND, disk_reserve=0, backlog_bytes=MIB)
    assert ca.next_request(copy) and drain(copy, cfg)["net"] == 1
    second = checkpoint.capture(copy.root, backup, cfg["source_review"], previous=first)
    final = tmp_path / "final"
    checkpoint.restore(backup, second["sha256"], final)
    replay = Inbox(final, "pc", KIND, disk_reserve=0, backlog_bytes=MIB)
    assert not drain(replay, cfg)
    assert settled(replay, plan) == settled(copy, plan)
    row = current(final)["site.com", 1999]
    assert decode((final / row["custodian_review"]["original"]).read_bytes()) == plan


def test_oversize_and_ineligible_remain_research(tmp_path):
    _, cfg, box = start(tmp_path, cold=False, records=1)
    with pytest.raises(ca.ResearchOnly):
        catalogue(box, cfg, ITEM.replace(b"1999", b"2003"))
    with pytest.raises(ca.ResearchOnly):
        catalogue(box, cfg, ITEM + ITEM.replace(b"Site.com", b"other.com"))
    selected, _ = catalogue(box, cfg, ITEM + ITEM.replace(b"Site.com", b"other.com"), wanted={("site.com", 1999)})
    assert len(selected["entries"]) == 1
    box.limits = Limits(compressed=64)
    with pytest.raises(ca.ResearchOnly):
        catalogue(box, cfg)
    assert not current(box.root) and not ca.next_request(box)


def test_cli_operator_stages_existing_copy_and_denies_worker(tmp_path, capsys):
    c, _, _, _ = setup_controller(tmp_path)
    receipt, (locate, body) = pair()
    source = tmp_path / "catalogue.html"
    source.write_bytes(ITEM)
    save(tmp_path / "copy.json", receipt)
    save(tmp_path / "locate.json", locate)
    (tmp_path / "availability.json").write_bytes(body)
    proposal = tmp_path / "proposal.json"
    config = ["--config", str(tmp_path / "node.json")]
    capsys.readouterr()
    ca.main(config + ["compile", "--profile", "pandora", "--source", str(source), "--receipt",
                      str(tmp_path / "copy.json"), "--reviewer", "operator", "--out", str(proposal)])
    created = json.loads(capsys.readouterr().out)
    ca.main(config + ["preview", "--proposal", str(proposal)])
    preview = json.loads(capsys.readouterr().out)
    assert created["approval"] == preview["approval"] and preview["prospective_keys"] == 1
    ca.main(config + ["approve", "--expected", preview["approval"], "--proposal", str(proposal),
                      "--receipt", str(tmp_path / "copy.json")])
    assert json.loads(capsys.readouterr().out)["state"] == "queued"
    assert ("site.com", 1999) not in current(c.root)
    assert ca.drain(c.inbox, c.settings, fence=c.fence)["net"] == 1
    assert not ca.drain(c.inbox, c.settings, fence=c.fence)
    worker = tmp_path / "worker.json"
    save(worker, dict(role="worker", state="worker", data_kind=KIND))
    with pytest.raises(ValueError, match="consumer"):
        ca.main(["--config", str(worker), "preview", "--proposal", str(proposal)])
