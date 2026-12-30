"""Offline periodical receipts through the actual reader, reviewer and single writer."""
from contextlib import closing
from copy import deepcopy
from hashlib import sha256
import os
from pathlib import Path
import socket
import time
from types import SimpleNamespace

import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, ia_metadata, ref
from d140_periodical_support import witness
from test_d140_local import current, start

from creeperman.d140 import (annual_queue, common, directory_edition_flow, edition_awards,
                             local, printed_schedule, printed_sites, probe, review_store)
from creeperman.d140.common import database, decode, fingerprint, save, sha
from creeperman.source_review import ReviewContext


SITES = b"""Web: https://alpha.com/nested/issue.pdf?id=6
Company www.second.org
Server www2.second.org
New http://third.com/
HTTP://UPPER.ORG/foo
"""
OTHERS = b"""Other alpha2.org
Contact contact@email.org
Mailbox contact@www.mail.org
Wrong https://fix . me.org/
"""
EXPECTED = {"alpha.com", "www.second.org", "www2.second.org", "third.com", "upper.org"}


def _packet(tmp_path, text, prior=()):
    """Mirror issue_growth_review's packet fixture without a publisher-specific column."""
    _, settings, inbox = start(tmp_path, cold=False, records=256, prior=prior)
    settings["pool_policies"] = True
    fleet = Documents(tmp_path / "fixture", limits=inbox.limits)
    # A multi-byte prefix distinguishes the OCR byte offset from a character index.
    body = "新闻 1999 / 2000\n".encode() + text + b"\n" + b" " * 2200
    task = witness(fleet.root)
    metadata = ia_metadata("issue-1999", "Weekly news", body)
    fleet.submit(task)
    assert fleet.collect(metadata, body)["state"] == "complete"
    settings["source_review"]["rules"][0]["input_sha256"] = ref(body)["sha256"]
    inbox.pull(fleet.central, {"w": fleet.box})
    batch, = local.consume(inbox, settings, processes=1)["batches"]
    item = edition_awards.packet(inbox, batch["batch_id"], batch["review_version"])
    assert set(current(inbox.root)) == set(prior)
    return settings, inbox, item, body, metadata


def _records(item):
    with Path(item["parser_cache"]["path"]).open("rb") as stream:
        for line, raw in enumerate(stream, 1):
            row = decode(raw)
            if row["record_type"] == "observation":
                yield row["record"]["hostname"], (line, sha256(raw).hexdigest(), row["record"])


def _context(settings, inbox):
    return closing(ReviewContext(local._configuration(inbox, settings), Path.cwd(), inbox.root / "cache"))


def _submit(tmp_path, settings, inbox, *, limit=2):
    with _context(settings, inbox) as ctx:
        return printed_sites.submit(inbox, ctx, sha(inbox.root / "authority/frozen.json"),
                                    None, tmp_path / "flow.sqlite", tmp_path / "edition-approved",
                                    limit=limit, seconds=10)


def test_printed_site_does_not_need_annual_projection_or_network(tmp_path, monkeypatch):
    settings, inbox, item, body, _ = _packet(tmp_path, (
        b"Mail editor@early.org\nSee https://early.org/site\n"
        b"See https://late.org/site\nMail editor@late.org\nMail only@absent.org\n"))
    monkeypatch.setattr(socket.socket, "connect", lambda *_: pytest.fail("unexpected network"))
    result = _submit(tmp_path, settings, inbox)
    assert result["entries"] == 2 and result["approvals"] == 1 and not result["errors"]
    request, = edition_awards._pending(inbox, tmp_path / "edition-approved")
    plan = decode(request.read_bytes())
    assert plan["batch"] == item["job"] and not plan["review_cost"]["requests"]
    for entry in plan["entries"]:
        field = entry["witness"]
        assert field["byte_offset"] == body.index(("https://" + field["hostname"]).encode())
    assert edition_awards.settle(inbox, settings, request, fence=lambda: None)["net"] == 2
    assert set(current(inbox.root)) == {("early.org", 1999), ("late.org", 1999)}
    assert not _submit(tmp_path, settings, inbox)["checked"]


def test_later_issue_survives_first_mention_migration_and_restart(tmp_path, monkeypatch):
    settings, inbox, old, _, _ = _packet(tmp_path, b"Mail editor@later.org\nName another.com\n")
    queue = annual_queue.Queue(inbox.root, tmp_path / "followup.sqlite")
    with _context(settings, inbox) as ctx:
        assert not queue.project(probe.Frozen(ctx.index, ctx.binding["id"], ctx.data_kind))["blocked"]
    fleet = Documents(tmp_path / "fixture", limits=inbox.limits)
    fleet.now += 86400
    body = b"See https://later.org/ and https://another.com/\n" + b" " * 2200
    fleet.submit(witness(fleet.root, "later-1999"))
    assert fleet.collect(ia_metadata("later-1999", "Weekly news", body), body)["state"] == "complete"
    inbox.pull(fleet.central, {"w": fleet.box})
    later, = local.consume(inbox, settings, processes=1)["batches"]
    with _context(settings, inbox) as ctx:
        assert not queue.project(probe.Frozen(ctx.index, ctx.binding["id"], ctx.data_kind))["blocked"]
    with database(queue.path) as db:
        assert set(map(tuple, db.execute("SELECT batch,role FROM issue_points"))) == {
            (old["job"], "literal_name"), (old["job"], "address_domain_only")}
    # A pre-upgrade journal has no cursor. Preserve its earlier terminal decision.
    journal = tmp_path / "flow.sqlite"
    with database(journal, schema="""CREATE TABLE printed(
        batch TEXT, version TEXT, recipe TEXT, status TEXT, next REAL, count INTEGER,
        approval TEXT, pending BLOB, PRIMARY KEY(batch,version,recipe));""") as db:
        db.execute("INSERT INTO printed VALUES(?,?,?,'covered_or_unproven',1e30,0,NULL,NULL)",
                   (old["job"], old["version"], printed_sites.RECIPE))
    monkeypatch.setattr(printed_schedule, "REVIEW_PAGE", 1)
    monkeypatch.setattr(socket.socket, "connect", lambda *_: pytest.fail("unexpected network"))
    with monkeypatch.context() as patch:
        def interrupted(*args):
            raise RuntimeError("after scheduling")
        patch.setattr(edition_awards, "packet", interrupted)
        with pytest.raises(RuntimeError, match="after scheduling"):
            _submit(tmp_path, settings, inbox)
    resumed = _submit(tmp_path, settings, inbox)
    assert not resumed["more_reviews"] and not resumed["remaining"] and not resumed["errors"]
    assert resumed["entries"] == 2 and resumed["checked"] == resumed["approvals"] == 1
    request, = edition_awards._pending(inbox, tmp_path / "edition-approved")
    assert decode(request.read_bytes())["batch"] == later["batch_id"]
    assert edition_awards.settle(inbox, settings, request, fence=lambda: None)["net"] == 2
    assert set(current(inbox.root)) == {("later.org", 1999), ("another.com", 1999)}
    assert not _submit(tmp_path, settings, inbox)["checked"]
    with database(journal) as db:
        assert db.execute("SELECT count(*) FROM printed").fetchone()[0] == 2
        db.execute("UPDATE printed_cursor SET anchor='changed'")
    with pytest.raises(ValueError, match="review history"):
        _submit(tmp_path, settings, inbox)


def test_queued_review_must_still_be_current_at_submission(tmp_path):
    settings, inbox, old, _, _ = _packet(tmp_path, b"See https://single.org/\n")
    inbox.rereview(old["job"])
    assert not _submit(tmp_path, settings, inbox)["checked"]
    settings["source_review"]["rules"] = []
    new, = local.consume(inbox, settings, processes=1)["batches"]
    assert new["review_version"] != old["version"]
    result = _submit(tmp_path, settings, inbox, limit=1)
    assert result["checked"] == result["entries"] == 1 and not result["errors"]
    request, = edition_awards._pending(inbox, tmp_path / "edition-approved")
    assert decode(request.read_bytes())["version"] == new["review_version"]
    assert edition_awards.settle(inbox, settings, request, fence=lambda: None)["net"] == 1
    assert set(current(inbox.root)) == {("single.org", 1999)}
    assert not _submit(tmp_path, settings, inbox)["checked"]


def test_explicit_receipt_outside_both_pages_is_reviewed_without_first_mention_index(tmp_path, monkeypatch):
    settings, inbox, _, _, _ = _packet(tmp_path, b"Letters editor@letters.org\n")
    fleet = Documents(tmp_path / "fixture",limits=inbox.limits)
    receipts = []
    for i,text in enumerate((b"See https://independent.org/\n", b"See https://other.org/\n")):
        fleet.now += 86400
        key = f"printed-{i}-1999"
        body = text + b" " * 2200
        fleet.submit(witness(fleet.root,key))
        assert fleet.collect(ia_metadata(key,"Weekly news",body),body)["state"] == "complete"
        inbox.pull(fleet.central, {"w":fleet.box})
        packet, = local.consume(inbox,settings,processes=1)["batches"]
        receipts.append(packet["batch_id"])
    queue = annual_queue.Queue(inbox.root,tmp_path/"followup.sqlite")
    with _context(settings,inbox) as ctx:
        assert not queue.project(probe.Frozen(ctx.index,ctx.binding["id"],ctx.data_kind))["blocked"]
    with database(queue.path,write=True) as db:
        assert db.execute("SELECT count(*) FROM origins WHERE batch=? AND literal=1",(receipts[0],)).fetchone()[0]
        db.execute("DROP TABLE issue_points")
    monkeypatch.setattr(printed_schedule,"REVIEW_PAGE",1)
    monkeypatch.setattr(socket.socket,"connect",lambda *_:pytest.fail("unexpected network"))
    journal, approved = tmp_path/"flow.sqlite",tmp_path/"approved"
    def run():
        with _context(settings,inbox) as ctx:
            return printed_sites.submit(inbox,ctx,sha(inbox.root/"authority/frozen.json"),queue.path,
                                        journal,approved,limit=1,seconds=12)
    first = run()
    assert first.get("hint_error") is None and first["hint_batches"] == 2
    assert first["more_reviews"] and first["offered"][0] == first["approvals"] == 1
    path, = edition_awards._pending(inbox,approved)
    assert decode(path.read_bytes())["batch"] == receipts[0]
    assert edition_awards.settle(inbox,settings,path,fence=lambda:None)["net"] == 1
    assert set(current(inbox.root)) == {("independent.org",1999)}
    second = run()
    assert second["hint_batches"] == 0 and second["approvals"] == 1
    path, = edition_awards._pending(inbox,approved)
    assert decode(path.read_bytes())["batch"] == receipts[1]
    with database(journal) as db:
        assert db.execute("SELECT count(*) FROM printed_hints").fetchone()[0] == 0


def test_single_slot_turns_keep_unmarked_and_retry_work_live(tmp_path,monkeypatch):
    journal = tmp_path/"flow.sqlite"
    inbox = SimpleNamespace(root=tmp_path,path=tmp_path/"inbox.sqlite")
    recipe = printed_sites.RECIPE
    with database(journal,schema=printed_schedule.DDL) as db, database(inbox.path,schema="""
        CREATE TABLE incoming(batch_id TEXT PRIMARY KEY,entry BLOB,state TEXT,result BLOB);
        CREATE TABLE reviews(batch_id TEXT,version TEXT,result BLOB,PRIMARY KEY(batch_id,version));
    """) as box:
        db.execute("INSERT INTO printed_cursor VALUES(?,'queued',0,NULL,0,0)",(recipe,))
        for batch,status in (("explicit","queued"),("new","fresh"),("ordinary","queued"),("failed","OSError")):
            db.execute("INSERT INTO printed VALUES(?,?,?,?,0,0,NULL,NULL)",(batch,"v",recipe,status))
            box.execute("INSERT INTO incoming VALUES(?,'{}','PROCESSED','same')",(batch,))
            box.execute("INSERT INTO reviews VALUES(?,'v','same')",(batch,))
        db.execute("INSERT INTO printed_hints VALUES(?,'explicit','v',1)",(recipe,))
    monkeypatch.setattr(printed_schedule,"_rank",lambda *_:1)
    counts = dict(offered=[0,0,0,0])
    offered = []
    for _ in range(6):
        with closing(printed_schedule._offers(inbox,journal,time.time(),time.monotonic()+5,counts)) as offers:
            offered.append(next(offers)[0])
    assert offered == ["explicit","new","explicit","ordinary","explicit","failed"]
    assert counts["offered"] == [3,1,1,1]
    # The first hint must be delivered before even reading cold records
    # from a lower-priority lane. An expensive sibling cannot consume its turn.
    monkeypatch.setattr(printed_schedule,"_rank",lambda *_:pytest.fail("premature cold read"))
    with closing(printed_schedule._offers(inbox,journal,time.time(),time.monotonic()+5,counts)) as offers:
        assert next(offers) == ("explicit","v")


def test_ready_cold_receipt_decoded_once_without_restore_or_reclassification(tmp_path, monkeypatch):
    settings, inbox, item, _, _ = _packet(tmp_path,b"See https://alpha.org/\n")
    folder = inbox.root/"reviews"/item["job"]/item["version"]
    assert review_store.ingest(inbox.root,floor=0)["inserted"] == 1
    os.utime(folder,(1,1))
    assert review_store.cool(inbox.root) == 1 and not folder.exists()
    calls = []
    decode_packet = review_store._decode
    def counted(row):
        calls.append(row["batch"])
        return decode_packet(row)
    monkeypatch.setattr(review_store,"_decode",counted)
    monkeypatch.setattr(review_store,"_restore",lambda *_:pytest.fail("warming an archived receipt"))
    journal = tmp_path/"flow.sqlite"
    with database(journal,schema=printed_schedule.DDL) as db:
        db.executemany("INSERT INTO printed_cursor VALUES(?,?,0,NULL,?,0)",
                       [(printed_sites.RECIPE,"queued",0),(printed_sites.RECIPE,"fresh",None)])
        db.execute("INSERT INTO printed VALUES(?,?,?,'queued',0,0,NULL,NULL)",
                   (item["job"],item["version"],printed_sites.RECIPE))
    stages = []
    with _context(settings,inbox) as ctx:
        result = printed_schedule.submit(inbox,ctx,sha(inbox.root/"authority/frozen.json"),
            None,journal,tmp_path/"edition-approved",limit=2,seconds=10,progress=stages.append)
    assert result["approvals"] == result["entries"] == 1 and not result["errors"]
    assert stages == ["reservations","review","intake"]
    assert calls == [item["job"]] and not folder.exists()
    assert {"packet","compile","screen","publish","intake","outbox","total"} <= result["seconds"].keys()
    request, = edition_awards._pending(inbox,tmp_path/"edition-approved")
    assert decode(request.read_bytes())["batch"] == item["job"]


def test_short_intake_turn_persists_only_complete_pages(tmp_path,monkeypatch):
    journal = tmp_path/"flow.sqlite"
    inbox = SimpleNamespace(root=tmp_path,path=tmp_path/"inbox.sqlite")
    recipe = printed_sites.RECIPE
    with database(journal,schema=printed_schedule.DDL):
        pass
    with database(inbox.path,schema="""
        CREATE TABLE incoming(batch_id TEXT PRIMARY KEY,entry BLOB,state TEXT,result BLOB);
        CREATE TABLE reviews(batch_id TEXT,version TEXT,result BLOB,PRIMARY KEY(batch_id,version));
    """) as box:
        for n in range(10):
            entry = common.wire(dict(task=dict(format="periodical"),manifest=dict(record_count=1)))
            box.execute("INSERT INTO incoming VALUES(?,?,'PROCESSED',?)",(str(n),entry,b"same"))
            box.execute("INSERT INTO reviews VALUES(?,'v',?)",(str(n),b"same"))
    ticks = [0]
    def delayed(*args,**kwargs):
        ticks[0] += 1
    monkeypatch.setattr(printed_schedule,"_prioritize",delayed)
    monkeypatch.setattr(printed_schedule,"_reopen",lambda *_:0)
    monkeypatch.setattr(printed_schedule,"time",SimpleNamespace(monotonic=lambda:ticks[0],time=time.time))
    monkeypatch.setattr(printed_schedule,"REVIEW_PAGE",4)
    monkeypatch.setattr(printed_schedule,"SLICE",2)
    first = dict(more_reviews=False)
    printed_schedule._schedule(inbox,journal,first,True,deadline=1)
    assert first["more_reviews"] and first["remaining"] == 4
    assert first["queued_cursor"] == 2 and first["fresh_cursor"] == 8
    second = dict(more_reviews=False)
    printed_schedule._schedule(inbox,journal,second,None,deadline=2)
    assert not second["more_reviews"] and second["remaining"] == 10
    with database(journal) as db:
        assert {r[0] for r in db.execute("SELECT batch FROM printed WHERE recipe=?",(recipe,))} == {
            str(n) for n in range(10)}


def test_only_approvals_consume_slots_and_cold_empty_issues_stay_cold(tmp_path, monkeypatch):
    settings, inbox, old, _, _ = _packet(tmp_path, b"Mail editor@later.org\n")
    folder = inbox.root / "reviews" / old["job"] / old["version"]
    assert review_store.ingest(inbox.root, floor=0)["inserted"] == 1
    os.utime(folder, (1, 1))
    assert review_store.cool(inbox.root) == 1 and not folder.exists()
    fleet = Documents(tmp_path / "fixture", limits=inbox.limits)
    for n, text in enumerate((b"https://later.org/", b"https://next.org/\nhttps://two.org/")):
        fleet.now += 86400
        issue = f"issue-{n}-1999"
        body = text + b"\n" + b" " * 2200
        fleet.submit(witness(fleet.root, issue))
        assert fleet.collect(ia_metadata(issue, "Weekly news", body), body)["state"] == "complete"
        inbox.pull(fleet.central, {"w": fleet.box})
        assert len(local.consume(inbox, settings, processes=1)["batches"]) == 1
    monkeypatch.setattr(printed_schedule, "REVIEW_PAGE", 1)
    first = _submit(tmp_path, settings, inbox, limit=1)
    assert first["more_reviews"] and first["no_web"] == 1 and not folder.exists()
    assert first["checked"] == first["entries"] == 2 and first["approvals"] == 1
    approved = tmp_path / "edition-approved"
    assert not _submit(tmp_path, settings, inbox, limit=1)["approvals"]
    request, = edition_awards._pending(inbox, approved)
    assert edition_awards.settle(inbox, settings, request, fence=lambda: None)["net"] == 2
    second = _submit(tmp_path, settings, inbox, limit=1)
    assert second["entries"] == second["approvals"] == 1 and not second["more_reviews"]
    request, = edition_awards._pending(inbox, approved)
    assert edition_awards.settle(inbox, settings, request, fence=lambda: None)["net"] == 1
    assert set(current(inbox.root)) == {(h, 1999) for h in ("later.org", "next.org", "two.org")}
    assert not _submit(tmp_path, settings, inbox)["remaining"] and not folder.exists()


def test_printed_sites_from_ordinary_issue_reach_the_single_writer(tmp_path):
    prior = {("prior.com", 1999)}
    covered = b"Web: http://same.org/\nWeb: https://prior.com/\n"
    settings, inbox, item, body, md = _packet(tmp_path, SITES + OTHERS + covered, prior)
    rows = dict(_records(item))
    assert rows["alpha2.org"][2]["ocr"]["role"] == "literal_name"
    assert rows["email.org"][2]["ocr"]["role"] == "address_domain_only"
    assert rows["www.mail.org"][2]["ocr"]["role"] == "address_domain_only"
    assert rows["fix.me.org"][2]["ocr"]["repair"]
    for host in ("www.second.org", "www2.second.org", "alpha.com"):
        assert not rows[host][2]["ocr"].get("literal_url")
    assert rows["third.com"][2]["ocr"]["literal_url"] == "http://third.com/"
    assert {"same.org", "prior.com"} <= rows.keys()
    frozen = sha(inbox.root / "authority/frozen.json")
    with _context(settings, inbox) as context:
        assert context.index.contains(1999, "same.org")
        plan = printed_sites.compile_plan(item, context, frozen, {(1999, "prior.com")})
        assert {e["selector"]["hostname"] for e in plan["entries"]} == EXPECTED
        assert plan["trial"] == "T2" and plan["spec"]["edition_year"] == 1999
        assert plan["spec"]["entry_relation"] == "printed_website_address"
        assert plan["review_cost"]["requests"] == plan["review_cost"]["bytes"] == 0
        for entry in plan["entries"]:
            selector = entry["selector"]
            line, digest, record = rows[selector["hostname"]]
            ocr = record["ocr"]
            assert ocr["role"] == "literal_web_address"
            assert ocr["date_sha256"] == ref(md)["sha256"]
            assert ocr["sha256"] == ref(body)["sha256"]
            assert entry["line"] == line and entry["row_sha256"] == digest
            assert selector["position"] == ["byte", ocr["byte_offset"]]
            assert selector["locator"] == ocr["locator"]
            assert selector["reference"] in (ocr["raw_token"], ocr.get("literal_url"))
            assert body.startswith(selector["reference"].encode("ascii"), ocr["byte_offset"])
            field = entry["witness"]
            assert field["metadata_sha256"] == ref(md)["sha256"]
            assert field["publication_date"] == "1999-06-01"
            assert field["input_sha256"] == ref(body)["sha256"]
            assert field["original_url"] == ocr.get("literal_url")
            assert field["raw_token"] == ocr["raw_token"]
            assert field["byte_offset"] == ocr["byte_offset"]
        decisions = edition_awards.decisions(item, plan, context, frozen)
        assert {(d["hostname"], d["year"]) for d in decisions} == {(h, 1999) for h in EXPECTED}
        assert all(d["initial_observation"]["year_evidence_for_target"] is False for d in decisions)
        assert all(d["evidence"]["year_evidence_for_target"] is True for d in decisions)
        assert all(d["evidence"]["kind"] == "printed_website_address" for d in decisions)
        assert printed_sites.compile_plan(item, context, frozen, {(1999, h) for h in rows}) is None
    assert set(current(inbox.root)) == prior
    path = tmp_path / "approved" / (fingerprint(plan) + ".json")
    save(path, plan)
    settled = edition_awards.settle(inbox, settings, path, fence=lambda: None)
    assert settled["net"] == len(EXPECTED)
    assert set(current(inbox.root)) == prior | {(h, 1999) for h in EXPECTED}
    assert not edition_awards.settle(inbox, settings, path, fence=lambda: None)


def test_issue_year_does_not_promote_mail_ocr_repairs_or_unqualified_names(tmp_path):
    settings, inbox, item, _, _ = _packet(tmp_path, OTHERS)
    assert set(dict(_records(item))) == {"alpha2.org", "email.org", "www.mail.org", "fix.me.org"}
    frozen = sha(inbox.root / "authority/frozen.json")
    with _context(settings, inbox) as context:
        assert printed_sites.compile_plan(item, context, frozen, set()) is None
    assert not current(inbox.root)


def test_printed_site_cannot_move_to_a_different_issue_year_or_position(tmp_path):
    settings, inbox, item, _, _ = _packet(tmp_path, SITES + b"Repeated http://third.com/\n")
    frozen = sha(inbox.root / "authority/frozen.json")
    with _context(settings, inbox) as context:
        # Existing evidence in another year never covers this year's exact key.
        plan = printed_sites.compile_plan(item, context, frozen, {(1998, h) for h in EXPECTED})
        assert len(plan["entries"]) == len(EXPECTED)
        assert len(edition_awards.decisions(item, plan, context, frozen)) == len(EXPECTED)
        for scope, key, value in (
            ("spec", "edition_year", 2000),
            ("spec", "issue_years", [1999, 2000]),
            ("spec", "entry_relation", "listed_website_entry"),
            ("spec", "date_locator", "metadata.date = 1999-06-02"),
            ("spec", "input_sha256", "a" * 64),
            ("entry", "row_sha256", "e" * 64),
            ("selector", "position", ["byte", 1]),
            ("selector", "hostname", "unprinted.org"),
            ("selector", "reference", "https://unprinted.org/"),
            ("witness", "metadata_sha256", "d" * 64),
            ("witness", "publication_date", "1999-06-02"),
            ("witness", "issue_id", "different-issue"),
            ("witness", "raw_token", "https://unprinted.org"),
        ):
            broken = deepcopy(plan)
            entry = broken["entries"][0]
            parts = {"spec": broken["spec"], "entry": entry, "selector": entry["selector"],
                     "witness": entry["witness"]}
            parts[scope][key] = value
            with pytest.raises(ValueError):
                edition_awards.decisions(item, broken, context, frozen)
    assert not current(inbox.root)


@pytest.mark.parametrize("published", (False, True))
def test_submit_recovers_same_approval_across_outbox_interruption(tmp_path, monkeypatch, published):
    settings, inbox, item, _, _ = _packet(tmp_path, SITES + OTHERS)
    frozen = sha(inbox.root / "authority/frozen.json")
    queue = annual_queue.Queue(inbox.root, tmp_path / "followup.sqlite")
    journal, approved = tmp_path / "flow.sqlite", tmp_path / "edition-approved"
    approved.mkdir()
    with database(journal, schema=directory_edition_flow.DDL):
        pass
    with _context(settings, inbox) as context:
        baseline = probe.Frozen(context.index, context.binding["id"], context.data_kind)
        assert queue.project(baseline)["blocked"] == 0
    with database(queue.path) as db:
        points = db.execute("SELECT batch,version,hostname FROM issue_points WHERE role='literal_web_address'")
        assert set(map(tuple, points)) == {(item["job"], item["version"], host) for host in EXPECTED}

    def run():
        with _context(settings, inbox) as context:
            return printed_sites.submit(inbox, context, frozen, queue.path, journal, approved, limit=2, seconds=10)

    def interrupted(path, value, **kwargs):
        if path.parent != approved:
            return save(path, value, **kwargs)
        if published:
            save(path, value, **kwargs)
        raise OSError("interrupted before journal acknowledgement")

    with monkeypatch.context() as patch:
        patch.setattr(common, "save", interrupted)
        with pytest.raises(OSError, match="interrupted before journal"):
            run()
    with database(journal) as db:
        row, = db.execute("SELECT * FROM printed")
        assert (row["batch"], row["version"], row["recipe"]) == (item["job"], item["version"], printed_sites.RECIPE)
        assert row["status"] == "submitted" and row["count"] == len(EXPECTED)
        plan = decode(row["pending"])
        assert row["approval"] == fingerprint(plan)
    request = approved / (fingerprint(plan) + ".json")
    assert request.exists() == published
    if published:
        assert decode(request.read_bytes()) == plan
    resumed = run()
    assert resumed["retried"] == 1 and resumed["checked"] == resumed["approvals"] == resumed["entries"] == 0
    assert not resumed["errors"] and resumed["remaining"] == 0
    assert list(approved.glob("*.json")) == [request] and decode(request.read_bytes()) == plan
    assert run()["retried"] == 0 and not current(inbox.root)
    with database(journal) as db:
        assert list(map(tuple, db.execute("SELECT approval,pending FROM printed"))) == [(request.stem, None)]
    assert edition_awards.settle(inbox, settings, request, fence=lambda: None)["net"] == len(EXPECTED)
    assert set(current(inbox.root)) == {(h, 1999) for h in EXPECTED}

    # A new recipe consults the actual ledger even though this issue is still in issue_points.
    monkeypatch.setattr(printed_sites, "RECIPE", "printed-site-fixture-next")
    covered = run()
    assert covered["checked"] == 1 and not covered["errors"]
    assert covered["entries"] == covered["approvals"] == 0 and run()["checked"] == 0
    with database(journal) as db:
        latest = db.execute("SELECT status,count,approval,pending FROM printed WHERE recipe=?",
                            (printed_sites.RECIPE,)).fetchone()
        assert tuple(latest) == ("covered_or_unproven", 0, None, None)
    assert list(approved.glob("*.json")) == [request]


def test_hold_reopens_only_receipts_skipped_for_that_key(tmp_path):
    from creeperman.discovery_policy import DDL
    inbox = SimpleNamespace(root=tmp_path)
    journal = tmp_path/"flow.sqlite"
    ledger = tmp_path/"authority/ledger.sqlite"
    ledger.parent.mkdir()
    recipe = printed_sites.RECIPE
    with database(ledger, schema=DDL) as db, database(journal, schema=printed_schedule.DDL) as flow:
        for n in range(2):
            key = (1999, f"member{n}.org")
            db.execute("INSERT INTO discovery_seen VALUES(?,?,?,?,?)",(key[1],key[0],str(n),0,"0.1"))
            prior = printed_schedule._Published(db)
            assert key in prior and prior.covered == {key}
            flow.execute("INSERT INTO printed VALUES(?,?,?,'covered_or_unproven',1e30,0,NULL,NULL)",
                         (str(n),"v",recipe))
            flow.execute("INSERT INTO printed_blocked VALUES(?,?,?,?,?)",(key[1],key[0],recipe,str(n),"v"))
    assert not printed_schedule._reopen(inbox, journal, recipe, 12)
    with database(ledger, write=True) as db:
        db.execute("INSERT INTO discovery_evidence_holds VALUES('member1.org',1999,'r',1,'1','x','[]','a')")
    assert printed_schedule._reopen(inbox, journal, recipe, 15) == 1
    assert not printed_schedule._reopen(inbox, journal, recipe, 16)
    with database(journal) as db:
        assert [tuple(x) for x in db.execute("SELECT batch,status,next FROM printed ORDER BY batch")] == [
            ("0","covered_or_unproven",1e30), ("1","queued",15)]
