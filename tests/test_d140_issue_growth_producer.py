"""Production D112 turn selection, publication receipts and crash replay, without HTTP."""
from copy import deepcopy

import pytest
from d140_periodical_support import document, page
from test_d140_periodical import emitted, setup

from creeperman.d140 import issue_growth as growth
from creeperman.d140 import periodical, source_tree
from creeperman.d140.common import database, decode, fingerprint, save


def _switch(producer, enabled=True, **options):
    path = producer.root / "growth.json"
    config = dict(schema=growth.SCHEMA, enabled=enabled, **options)
    save(path, config, replace=True)
    return config


def _sample():
    # Both match FOCUS76. The legacy guide order ranks the handbook first.
    return page(document("micro_IA001", title="Summer Handbook"),
                document("micro_IA002", title="ISP Directory"),
                document("micro_IA003", title="ISP Directory", **{"access-restricted-item": True}),
                document("micro_IA004", title="ISP Directory", is_dark=True),
                document("micro_IA005", title="ISP Directory", year=2004),
                document("micro_IA006", title="ISP Directory", format=["Image"]))


def _decision(producer):
    with database(producer.path) as db:
        row = db.execute("""SELECT s.decision,d.features FROM searches s
                            JOIN decisions d ON s.decision=d.digest ORDER BY s.id DESC LIMIT 1""").fetchone()
    value = decode(row[1])
    assert fingerprint(value) == row[0]
    return value


def test_optional_switch_retains_control_feed_bytes_and_ordinary_order(tmp_path):
    old, _, _ = setup(tmp_path / "control")
    off, _, _ = setup(tmp_path / "off")
    _switch(off, enabled=False)
    first = old.tick(lambda _: _sample(), demand=4)
    second = off.tick(lambda _: _sample(), demand=4)
    assert first == second
    assert [v["id"] for v in emitted(old, first)] == ["micro_IA001", "micro_IA002"]
    assert (old.directory / first["feed"]).read_bytes() == (off.directory / second["feed"]).read_bytes()
    assert _decision(old) == _decision(off) and "issue_growth" not in _decision(old)


def test_eligible_search_and_title_priority_have_existing_witness_and_cost(tmp_path):
    producer, _, _ = setup(tmp_path)
    config = _switch(producer, families=["isp"], years=[1999])
    calls = []
    raw = _sample()

    def request(url):
        calls.append(url)
        return raw

    request.receipt = {"attempt_id": "grant-1", "requests": 1, "bytes": len(raw)}
    event = producer.tick(request, demand=10)
    first, second = emitted(producer, event)
    assert [first["id"], second["id"]] == ["micro_IA002", "micro_IA001"]
    assert event["topic"] == growth.PREFIX + "isp-1999"
    assert event["diagnostics"]["issue_growth"]["accepted_titles"] == {"isp-directory": 1}
    assert event["diagnostics"]["issue_growth"]["policy"] == fingerprint(config)
    assert _decision(producer)["issue_growth"] == config
    assert len(calls) == 1 and calls[0] == first["query_url"] == second["query_url"]
    assert first["query_attempt"] == "grant-1" and first["query_receipt"] == event["query_receipt"]
    assert first["doc_index"] == 1 and second["doc_index"] == 0
    with database(producer.path) as db:
        row, = db.execute("SELECT state,total,sent,cost FROM searches").fetchall()
        assert tuple(row[:3]) == ("ok", 2, 2) and decode(row[3]) == request.receipt
    leaf = source_tree.classify(dict(format="periodical", edition=first, provider="ia"))
    assert (leaf.rank, leaf.category, leaf.role, leaf.year) == ("A2", "isp-directory-trial", "ocr", 1999)
    assert not any(k in first for k in ("observed_year", "website_year", "entry_selectors"))


@pytest.mark.parametrize("family,rank", [
    ("isp", "A2"), ("regional", "A2"), ("web", "A4"), ("subject", "A4"),
    ("resources", "A4"), ("rated", "A4"),
])
def test_opaque_identifier_prior_requires_closed_query_and_literal_year(tmp_path, family, rank):
    producer, _, _ = setup(tmp_path)
    _switch(producer, families=[family], years=[1999])
    event = producer.tick(lambda _: page(document("micro_IA001")), demand=1)
    ed, = emitted(producer, event)
    assert growth.hint(ed)[0] == rank and growth.hint(ed)[1].endswith("-trial")
    for change in (dict(year=2000), dict(year=2000, date="2000-01-01"), dict(date="1999-02-29"),
                   dict(query_url=ed["query_url"].replace("archive.org", "other.example.org")),
                   dict(query_url=producer.program.url(producer.program.CONSTRAINT + "subject:news", 1)),
                   dict(topic=ed["topic"] + "-other"), dict(producer="unknown"), dict(query_receipt="bogus")):
        assert growth.hint(dict(ed, **change)) is None
    modified = deepcopy(ed)
    modified["query_url"] = modified["query_url"].replace("page=1", "page=2")
    assert growth.hint(modified) == growth.hint(ed)


@pytest.mark.parametrize("original", [True, False])
def test_recovery_keeps_frozen_decision_after_switch_changes(tmp_path, monkeypatch, original):
    producer, args, _ = setup(tmp_path)
    if original:
        _switch(producer, families=["isp"], years=[1999])

    def interrupt(*args):
        raise OSError("interrupted before stage")

    with monkeypatch.context() as patch:
        patch.setattr(periodical, "_ordered", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            producer.tick(lambda _: _sample(), demand=1)
    _switch(producer, enabled=not original)
    recovered = periodical.Producer(**args)
    no_request = lambda _: pytest.fail("paid query repeated")
    first = recovered.tick(no_request, demand=1)
    second = recovered.tick(no_request, demand=10)
    actual = [v["id"] for event in (first, second) for v in emitted(recovered, event)]
    assert actual == (["micro_IA002", "micro_IA001"] if original else ["micro_IA001", "micro_IA002"])
    assert ("issue_growth" in _decision(recovered)) is original
    assert first["remaining"] == 1 and second["remaining"] == 0
    with database(producer.path) as db:
        assert db.execute("SELECT count(*) FROM searches").fetchone()[0] == 1


def test_emitting_cursor_replayed_before_rollback_and_next_ordinary_turn(tmp_path):
    producer, args, clock = setup(tmp_path)
    _switch(producer)
    visible = []

    def request(_):
        return _sample()

    def interrupted(name, receipt):
        visible.append((name, (producer.directory / name).read_bytes()))
        raise RuntimeError("after sealing")

    request.sealed = interrupted
    with pytest.raises(RuntimeError, match="after sealing"):
        producer.tick(request, demand=1)
    (producer.root / "growth.json").unlink()
    recovered = periodical.Producer(**args)
    no_request = lambda _: pytest.fail("provider called instead of replay")
    first = recovered.tick(no_request, demand=9)
    assert first["created"] == 1 and first["remaining"] == 1
    assert visible == [(first["feed"], (recovered.directory / first["feed"]).read_bytes())]
    assert recovered.tick(no_request, demand=9)["remaining"] == 0
    clock.now += 60
    result = recovered.tick(lambda _: page(document("new-ordinary")), demand=1)
    assert not result["topic"].startswith(growth.PREFIX) and "issue_growth" not in _decision(recovered)


@pytest.mark.parametrize("bad", [
    {"years": [2002]}, {"years": [1999, 1999]}, {"years": [True]}, {"families": []},
    {"families": ["unreviewed"]}, {"families": ["isp", "isp"]}, {"url": "https://example.org"},
])
def test_bad_trial_config_cannot_inject_search_or_stop_ordinary_supply(tmp_path, bad):
    producer, _, _ = setup(tmp_path)
    _switch(producer, **bad)
    with pytest.raises(ValueError):
        growth.load(producer.root / "growth.json")
    result = producer.tick(lambda _: _sample(), demand=1)
    assert result["diagnostics"]["issue_growth"]["state"] == "invalid_config_using_d112"
    assert not result["topic"].startswith(growth.PREFIX)
    assert [v["id"] for v in emitted(producer, result)] == ["micro_IA001"]


def test_denied_grant_does_not_spend_a_trial_or_advance_its_cursor(tmp_path):
    producer, _, _ = setup(tmp_path)
    _switch(producer, families=["isp", "subject"], years=[1999])
    urls = []
    assert producer.tick(lambda u: urls.append(u), demand=0)["state"] == "buffered"
    assert not urls
    assert producer.tick(lambda u: urls.append(u), demand=1)["state"] == "provider_wait"
    with database(producer.path) as db:
        assert not db.execute("SELECT 1 FROM searches").fetchone()
        assert not db.execute("SELECT 1 FROM decisions").fetchone()
    event = producer.tick(lambda u: urls.append(u) or _sample(), demand=1)
    assert urls == [urls[0]] * 2 and event["topic"] == growth.PREFIX + "isp-1999"


def test_registered_issue_trial_traverses_discovery_grant_supply_frontier_and_native_worker(tmp_path):
    from d140_document_support import ROBOTS, ia_metadata
    from d140_support import responses
    from test_d140_discovery import factory
    from test_d140_documents import unpack

    query = page(document("micro_IA002", title="ISP Directory"),
                 document("dark", title="ISP Directory", is_dark=True))
    fleet, owner, feeder = factory(tmp_path, opener=responses(ROBOTS, (200, {}, query)))
    _switch(owner.producer, families=["isp"], years=[1999])
    fleet.worker.tick()
    event = owner.tick()
    assert event["feed"] and event["decisions"] == 1
    assert feeder.tick()["created"] == 1
    with database(fleet.central.path) as db:
        first = decode(db.execute("SELECT description FROM tasks ORDER BY rowid LIMIT 1").fetchone()[0])
        grant = db.execute("SELECT attempt_id,cost FROM discovery_attempts").fetchone()
        assert first["edition"]["id"] == "micro_IA002" and first["edition"]["query_attempt"] == grant[0]
        assert decode(grant[1])["requests"] == 2
        leaf = source_tree.classify(first)
        assert (leaf.rank, leaf.role, leaf.year) == ("A2", "ocr", 1999)
    raw = b"Readers' letters http://other.com/ end\n" + b" " * 2200
    md = ia_metadata("micro_IA002", "ISP Directory", raw)
    result = fleet.collect(md, raw)
    assert result["state"] == "complete"
    [row] = unpack(fleet)
    assert row["record"]["publication_year"] == 1999 and row["record"]["observed_year"] is None
    assert row["record"]["year_evidence_for_target"] is False
    with database(fleet.central.path) as db:
        assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (
            5, len(query) + len(md) + len(raw))
