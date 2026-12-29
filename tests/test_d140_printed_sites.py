"""Offline periodical receipts through the actual reader, reviewer and single writer."""
from contextlib import closing
from copy import deepcopy
from hashlib import sha256
from pathlib import Path

import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, ia_metadata, ref
from d140_periodical_support import witness
from test_d140_local import current, start

from creeperman.d140 import annual_queue, common, directory_edition_flow, edition_awards, local, printed_sites, probe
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
