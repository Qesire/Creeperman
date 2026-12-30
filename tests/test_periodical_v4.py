from copy import deepcopy
import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents, edition
from test_d140_documents import unpack
from test_d140_periodical_v3 import submit_version
from test_d140_printed_sites import _packet, _context, _records
from test_d140_local import current
from creeperman.d140 import annual_queue, edition_awards, native, ocr, periodical_v3 as reader, printed_sites, probe
from creeperman.d140.common import database, fingerprint, save, sha

BODY = ("Website: alpha.org\nHomepage: sub.beta.org/page/www.path.org\nURL: gamma.com:8080/path\n"
        "网站：中文.example.org\n網址：cn.example.org\nサイト: notsure.org\n"
        "Website: mail@example.org\nDNS: mail.org\nWebsite: a.org@mail.org\nWebsite: a.org . com\n"
        "FTP://www.store.org/foo\nhttps://legit.org/dir/www.also.org\nWeb: www.also.org\n"
        "http://site.org/path/www.inner.org\nURL: broken . org\n").encode()
WEB = {"alpha.org", "sub.beta.org", "gamma.com", "cn.example.org", "legit.org", "www.also.org", "site.org"}


def test_v4_has_distinct_wire_key_and_v3_keeps_old_occurrences():
    versions = native.versions(["periodical"])
    assert versions["periodical-v4"] == native.version("periodical") != versions["periodical-v3"]
    assert versions["periodical-v3"] == native.EDITION_V3
    for i in range(1, 5):
        key = "periodical" if i == 1 else f"periodical-v{i}"
        task = dict(format="periodical", parser_version=versions[key], capabilities=["periodical"],
                    evidence_schema=native.SCHEMA)
        assert native.adapter(task) == key and native.compatible(task)
        assert native.edition_v4(task) == (i == 4)
    data = (BODY, dict(source_file="scan.txt", year=1999, field_date="1999"), 0, ocr.load_labels()[1])
    legacy = {r["hostname"]:r for r in reader.rows(reader.Packet(data))}
    latest = {r["hostname"]:r for r in reader.rows(reader.PrintedPacket(data))}
    assert legacy["alpha.org"]["role"] == "literal_name"
    assert legacy["www.also.org"]["byte_offset"] == BODY.index(b"www.also.org")
    assert latest["www.also.org"]["byte_offset"] == BODY.rindex(b"www.also.org")
    assert {h for h,r in latest.items() if r.get("role") == "literal_web_address"} == WEB


def test_original_v3_still_executes_and_validates_original_grammar(tmp_path, monkeypatch):
    fleet = Documents(tmp_path)
    body = BODY + b"\nhttps://fix . me.org/\n"
    hit, metadata = edition(tmp_path, body)
    original = submit_version(fleet, hit, monkeypatch, native.EDITION_V3)
    assert fleet.collect(metadata, body)["state"] == "complete"
    entry, = fleet.pending()
    assert native.adapter(entry["task"]) == "periodical-v3"
    assert native.compatible(entry["task"]) and not native.edition_v4(entry["task"])
    rows = {r["record"]["hostname"]: r["record"]["ocr"] for r in unpack(fleet)}
    assert rows["alpha.org"]["role"] == "literal_name"
    assert rows["www.also.org"]["byte_offset"] == body.index(b"www.also.org")
    assert rows["fix.me.org"]["repair"] == reader.RULE
    assert fleet.submit(hit)["existing"] == [original]


def test_v4_website_label_survives_the_actual_writer_and_is_not_retroactive(tmp_path):
    settings, inbox, item, body, _ = _packet(tmp_path, BODY)
    rows = dict(_records(item))
    task = item["task"]
    assert native.edition_v4(task["d140"]["task"])
    for h in ("alpha.org", "sub.beta.org", "gamma.com", "cn.example.org"):
        record = rows[h][2]
        o = record["ocr"]
        assert reader.labelled(o) and not record.get("original_url")
        start = int(o["entry_context_locator"].split(":byte:")[1].split("-")[0])
        assert body.startswith(o["entry_context"].encode(), start)
        assert body.startswith(o["raw_token"].encode(), o["byte_offset"])
        changed = deepcopy(task)
        changed["d140"]["task"]["parser_version"] = native.EDITION_V3
        assert not printed_sites.witness(changed, record)
        for field, value in [("entry_context", "DNS: " + h), ("entry_context_locator", "scan:byte:0-1")]:
            damaged = deepcopy(record)
            damaged["ocr"][field] = value
            assert not printed_sites.witness(task, damaged)
    queue = annual_queue.Queue(inbox.root, tmp_path / "followup.sqlite")
    frozen = sha(inbox.root / "authority/frozen.json")
    with _context(settings,inbox) as context:
        queue.project(probe.Frozen(context.index, context.binding["id"], context.data_kind))
        with database(queue.path) as db:
            assert {r[0] for r in db.execute("SELECT hostname FROM issue_points WHERE role='literal_web_address'")} == WEB
        plan = printed_sites.compile_plan(item, context, frozen, set())
        decisions = edition_awards.decisions(item, plan, context, frozen)
        assert {(d["hostname"], d["year"]) for d in decisions} == {(h,1999) for h in WEB}
        assert any(d["evidence"]["witness"].get("entry_context") == "Website: alpha.org" for d in decisions)
    request = tmp_path / "approved" / (fingerprint(plan) + ".json")
    save(request, plan)
    assert edition_awards.settle(inbox, settings, request, fence=lambda: None)["net"] == len(WEB)
    assert set(current(inbox.root)) == {(h,1999) for h in WEB}
