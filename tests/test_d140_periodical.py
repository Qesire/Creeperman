"""Compare the real D112 chooser and ordering against D140. No external HTTP or services."""
from __future__ import annotations

import sqlite3
import sys
import time
from contextlib import closing
from types import SimpleNamespace

import pytest
from d140_periodical_support import document, inputs, page, witness

from creeperman.core import sha
from creeperman.d140 import history, periodical, supply
from creeperman.d140.common import MIB, database, decode, fingerprint, save
from creeperman.locking import CollectorBusy, collector_lock

KIND = "synthetic_fixture"
OPTIONS = {"provider": "ia", "transport": "https", "contract": "fixture", "requests_max": 6,
           "bytes_max": 12*MIB, "output_max_bytes": 8*MIB}


def setup(root, *, options=OPTIONS, blocked=(), **custom):
    clock = SimpleNamespace(now=10000)
    args = dict(state=root / "state", directory=root / "feeds", kind=KIND, clock=lambda: clock.now,
                options=options, **inputs(root, blocked=blocked), **custom)
    return periodical.Producer(**args), args, clock


def emitted(producer, event):
    path = producer.directory / event["feed"]
    receipt = decode((path.parent / (path.name + supply.SUFFIX)).read_bytes())
    assert receipt["sha256"] == sha(path) and receipt["bytes"] == path.stat().st_size
    assert receipt["data_kind"] == producer.kind
    rows = []
    for record in path.read_bytes().splitlines():
        entry = decode(record)
        value = periodical.validate_source(entry.pop("source"), producer.kind, pages=producer.pages)
        assert entry == producer.options
        rows.append(value)
    assert len(rows) == event["created"]
    return rows


def legacy(root, *, parent=None, owned=None, shelf=None):
    path = root / "old.sqlite"
    source = periodical.generator()
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript(source.SCHEMA)
        if parent:
            reference, topic, link = parent
            db.execute("""INSERT INTO searches VALUES(1,1,?,?,?,5000,900,800,'ok',2)""",
                       (topic, link, reference))
            db.execute("""INSERT INTO searches VALUES(2,4,'ordinary',?,?,100,4,1,'ok',1)""",
                       (source.url(source.CONSTRAINT + "subject:news", 1), "9"*64))
        if owned:
            for index, (table, item) in enumerate(zip(("editions", "win64"), owned)):
                db.execute(f"INSERT INTO {table}({source.COLS}) VALUES(?,?,?,?,?,?,?)",
                           (item, "archive", "a"*64, index, 1999, "1999-01-01", source.tag(item)))
        if shelf:
            link = source.url(source.CONSTRAINT + "collection:fixture-news", 1)
            rows, count, found = source.candidates(shelf, link, set(), {})
            db.execute("""INSERT INTO searches(at,topic,url,sha,found,received,added,state,elapsed)
                           VALUES(3,'shelf',?,?,?,?,?,'ok',1)""",
                       (link, source.sha(shelf), found, count, len(rows)))
            db.executemany(f"INSERT INTO shelf64({source.COLS}) VALUES(?,?,?,?,?,?,?)", rows)
    return path


def test_native_gain_choice_candidate_order_and_provenance_match_old_publisher(tmp_path):
    # This is the sole call to the retired publisher, on an in-memory copy
    # with supplied bytes. No D112 service or network code is called.
    old = periodical.generator(clock=lambda: 10000)
    link = old.url(old.CONSTRAINT + "collection:synthetic", 1)
    reference = next(iter(old.REFERENCE112))
    frozen = legacy(tmp_path, parent=(reference, "ordinary", link))
    feedback = tmp_path / "live.json"
    live = {"fixture-news": {"attempts": 12, "success": 7, "url_units": 124, "urls": 2, "seconds": 5}}
    save(feedback, {"at": 9990, "data_kind": KIND, "data": live})
    producer, _, _ = setup(tmp_path, history=frozen, feedback=feedback, blocked=[old.tag("reserved")])
    origin_sha = sha(frozen)
    old.P = tmp_path
    rows = [document(f"entry-{i}", title=f"Weekly news {i}",
                     collection=[("fixture-news", "greekgovernmentgazette", "science")[i % 3]])
            for i in range(25)]
    rows += [
        document("Guide", title="Internet Guide"),
        document("opportunity", title="Overseas summer school"),
        document("reserved"),
        document("ineligible", collection=["inlibrary"]),
        document("invalid", year=1998),
        document("private", **{"access-restricted-item": True}),
        document("blocked", is_dark=True),
        document("non-ocr", format=["Image"]),
        document("entry-5"),
    ]
    raw = page(*rows, start=2500, found=5000)
    with closing(sqlite3.connect(frozen)) as original, closing(sqlite3.connect(":memory:")) as db:
        original.backup(db)
        scores = old.ranking(producer.seed["history"], live)
        topic, child = old.choose69(db, producer.seed, scores, live, [], {})
        assert topic == "gain112-" + reference[:12] and child == old.url(old.parse(link)[0], 2)
        with db:
            db.execute("INSERT INTO searches(id,at,topic,url,state) VALUES(3,10000,?,?,'started')", (topic, child))
            old.save(db, "recent", {"at": 9990, "data": live})
        receipt = old.publish(db, 3, child, raw, time.monotonic(), producer.seed, scores)
        expected = db.execute(f"SELECT {old.COLS} FROM editions ORDER BY seq").fetchall()
        diagnostics = old.stored(db, "diagnostics69", [])[-1]

    def request(url):
        assert url == child
        return raw

    request.receipt = {"attempt": "control", "requests": 1, "bytes": len(raw)}
    result = producer.tick(request, demand=100)
    assert result["topic"] == topic
    assert result["created"] == receipt["accepted"] == len(expected) > 0
    assert result["diagnostics"]["deferred106"] == diagnostics["deferred106"] > 0
    assert result["diagnostics"]["reserved"] == 1
    assert fingerprint({k: result["diagnostics"][k] for k in diagnostics}) == fingerprint(diagnostics)
    actual = emitted(producer, result)
    assert [(r["id"], r["series"], r["query_sha256"], r["doc_index"], r["year"], r["date"],
             bytes.fromhex(r["alias"])) for r in actual] == expected
    assert all(r["id"] == rows[r["doc_index"]]["identifier"] and r["query_url"] == child for r in actual)
    assert sha(frozen) == origin_sha
    with database(producer.path) as db:
        event = db.execute("SELECT * FROM searches ORDER BY id DESC LIMIT 1").fetchone()
        assert event["state"] == "ok" and decode(event["cost"]) == request.receipt
        assert fingerprint(decode(event["diagnostics"])) == fingerprint(result["diagnostics"])
        policy = db.execute("SELECT features FROM decisions WHERE digest=?", (event["decision"],)).fetchone()[0]
        assert decode(policy)["live"] == live
        assert decode(policy)["cohorts"] == fingerprint(old.REFERENCE112)


def test_exact_reservations_do_not_drop_independent_editions_with_a_shared_title(tmp_path):
    program = periodical.generator()
    tag = program.tag(("fixture-news", "1999-06-01", "weekly news"))
    producer, _, clock = setup(tmp_path, blocked=(tag, program.tag("skip-me")))
    raw = page(document("one"), document("two"), document("Skip-Me"), document("two"))
    result = producer.tick(lambda link: raw, demand=5)
    assert {row["id"] for row in emitted(producer, result)} == {"one", "two"}
    assert result["diagnostics"]["alias_only"] == 2
    assert result["diagnostics"]["reserved"] == 1
    clock.now += 60
    replay = producer.tick(lambda link: raw, demand=5)
    assert not replay["created"] and replay["diagnostics"]["duplicates"] == 2
    assert len(list(producer.directory.glob("*.jsonl"))) == 1


def test_legacy_attempts_and_assignments_quarantined_and_unissued_shelf_first(tmp_path):
    shelf = page(document("new-issue"))
    path = legacy(tmp_path, owned=["edition", "windows"], shelf=shelf)
    registry = tmp_path / "registry.sqlite"
    with closing(sqlite3.connect(registry)) as db:
        db.executescript("""CREATE TABLE jobs(id); CREATE TABLE done(id,outcome);
                            INSERT INTO jobs VALUES('in-flight'),('consumed');
                            INSERT INTO done VALUES('consumed','ok'),('failure','unsupported');""")
    directory = tmp_path / "inventory"
    history.inventory(directory, {"d112": path, "registry": registry}, data_kind=KIND)
    producer, _, clock = setup(tmp_path, history=directory)

    def forbidden(link):
        pytest.fail("request before staging finished")

    missing = producer.tick(forbidden, demand=2)
    assert missing["state"] == "missing_page" and missing["remaining"] == 1
    (producer.pages / (missing["query_sha256"] + ".json")).write_bytes(shelf)
    assert emitted(producer, producer.tick(forbidden, demand=2))[0]["id"] == "new-issue"
    clock.now += 120
    raw = page(*(document(item, title=item) for item in
                 ["EDITION", "windows", "In-flight", "consumed", "failure", "new-issue", "fresh"]))
    result = producer.tick(lambda link: raw, demand=5)
    assert [r["id"] for r in emitted(producer, result)] == ["fresh"]
    assert result["diagnostics"]["duplicates"] == 6
    with database(producer.path) as db:
        assert {r[0] for r in db.execute("SELECT id FROM editions")} == {"edition", "new-issue", "fresh"}
        assert dict(db.execute("SELECT origin,origin_seq FROM catalogue WHERE origin <> 'd140'")) == {
            "editions": 1, "win64": 1, "shelf64": 1}
        assert dict(db.execute("SELECT id,disposition FROM legacy_items")) == {
            "in-flight": "allocated", "consumed": "returned", "failure": "returned"}
        assert dict(db.execute("SELECT id,outcome FROM legacy_items")) == {
            "in-flight": None, "failure": "unsupported", "consumed": "ok"}
    (directory / "d112.sqlite").write_bytes(b"changed")
    with pytest.raises(ValueError, match="digest"):
        setup(tmp_path, history=directory)


def test_sealed_chunk_crash_restarts_with_same_bytes_and_never_reclaims_page(tmp_path, monkeypatch):
    producer, args, clock = setup(tmp_path)
    calls = []

    def get(url):
        calls.append(url)
        return page(*(document(f"issue-{i}", title=f"Title {i}") for i in range(5)))

    assert producer.tick(get, demand=0)["state"] == "buffered"
    with collector_lock(producer.path), pytest.raises(CollectorBusy):
        producer.tick(get, demand=1)
    assert not calls
    seal = supply.seal

    def crash(path, kind):
        seal(path, kind)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(supply, "seal", crash)
        with pytest.raises(KeyboardInterrupt):
            producer.tick(get, demand=2)
    with database(producer.path) as db:
        assert tuple(db.execute("SELECT state,added,sent,emitting FROM searches").fetchone()) == ("staged", 5, 0, 2)
    original, = producer.directory.glob("*.jsonl")
    checksum = sha(original)
    clock.now += 3600
    restarted = periodical.Producer(**args)
    replay = restarted.tick(get, demand=3)
    assert replay["feed"] == original.name and sha(original) == checksum
    assert replay["remaining"] == 3 and replay["created"] == 2
    last = restarted.tick(get, demand=3)
    assert last["remaining"] == 0
    editions = emitted(producer, replay) + emitted(producer, last)
    assert {row["doc_index"] for row in editions} == set(range(5)) and len(calls) == 1
    with database(producer.path) as db:
        assert tuple(db.execute("SELECT state,sent,emitting FROM searches").fetchone()) == ("ok", 5, 0)


def test_bad_or_missing_response_does_not_complete_or_book_free_requests(tmp_path):
    producer, args, clock = setup(tmp_path)
    assert producer.tick(lambda url: None, demand=1)["state"] == "provider_wait"
    with database(producer.path) as db:
        assert not db.execute("SELECT 1 FROM searches").fetchone()
        assert not db.execute("SELECT 1 FROM decisions").fetchone()
    with pytest.raises(TimeoutError):
        producer.tick(lambda url: (_ for _ in ()).throw(TimeoutError()), demand=1)
    assert periodical.Producer(**args).tick(lambda url: pytest.fail("cooldown"), demand=1)["state"] == "cooldown"
    for raw in (b" ", b"rate limit exceeded", page(document(), start=2500),
                page(document(), found=0), b"x"*(2*MIB+1)):
        clock.now += 8000
        with pytest.raises(ValueError):
            producer.tick(lambda url, data=raw: data, demand=2)
    clock.now += 8000
    empty = producer.tick(lambda url: page(), demand=1)
    assert empty["state"] == "empty" and empty["diagnostics"]["accepted"] == 0
    with database(producer.path) as db:
        assert db.execute("SELECT count(*) FROM searches WHERE state='ok'").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM searches WHERE state<>'ok'").fetchone()[0] == 6
    assert not list(producer.directory.glob("*.jsonl"))


def test_canonical_edition_requires_immutable_typed_page_and_receipt(tmp_path):
    source = witness(tmp_path)
    edition = periodical.validate_source(source, KIND)
    pages = tmp_path / "pages"
    assert periodical.validate_source(source, KIND, pages=pages) == edition
    for changes in ({"doc_index": 1}, {"doc_index": False}, {"date": "1999-03-03"}, {"year": 2001},
                    {"fetched_at": 1}, {"topic": "unauthenticated"}, {"series": "other"},
                    {"query_url": edition["query_url"] + "&q=other"}):
        with pytest.raises(ValueError):
            periodical.validate_source({**source, "edition": {**edition, **changes}}, KIND, pages=pages)
    with pytest.raises(ValueError):
        periodical.validate_source({**source, "data_kind": "recorded"}, "recorded", pages=pages)
    with pytest.raises(ValueError):
        periodical.validate_source({**source, "source_url": "https://example.org"}, KIND, pages=pages)
    hit = pages / (edition["query_sha256"] + ".json")
    hit.write_bytes(page(document("issue-1998")))
    with pytest.raises(ValueError, match="changed"):
        periodical.validate_source(source, KIND, pages=pages)
    hit.unlink()
    with pytest.raises(ValueError, match="missing"):
        periodical.validate_source(source, KIND, pages=pages)


def test_d112_program_pins_and_new_query_feedback_are_private(tmp_path, monkeypatch):
    before = list(sys.path)
    original = periodical.generator()
    key = "4"*64
    half = [50, 48, 29, 500000, 850000]
    cohorts = {key: [[x*2 for x in half], half, half]}
    alternate = periodical.generator(cohorts=cohorts)
    assert len(original.REFERENCE112) == 10 and set(alternate.REFERENCE112) == {key}
    assert original.REFERENCE112 == periodical.generator().REFERENCE112 and sys.path == before
    query = original.CONSTRAINT + "collection:synthetic"
    frozen = legacy(tmp_path, parent=(key, "normal", original.url(query, 1)))
    with closing(sqlite3.connect(frozen)) as db:
        assert alternate.choose69(db, {}, {}, {}, [], {}) == ("gain112-" + key[:12], original.url(query, 2))
        assert not original.choose69(db, {}, {}, {}, [], {})[0].startswith("gain112-")
    half[-1] += 1
    with pytest.raises(ValueError, match="halves"):
        periodical.generator(cohorts=cohorts)
    # The already constructed version keeps its validated input.
    assert alternate.REFERENCE112[key][1][-1] == 850000
    with monkeypatch.context() as patch:
        patch.setattr(periodical, "_RELEASE", tmp_path)
        periodical._pinned.cache_clear()
        (tmp_path / "SHA256SUMS").write_text("untrusted")
        with pytest.raises(ValueError, match="manifest"):
            periodical.generator()


def test_reservation_and_snapshot_kind_never_change_implicitly(tmp_path):
    _, args, _ = setup(tmp_path)
    with pytest.raises(ValueError, match="identity mismatch"):
        periodical.Producer(**{**args, "kind": "recorded"})
    with pytest.raises(ValueError, match="identity mismatch"):
        periodical.Producer(**{**args, "options": {**OPTIONS, "provider": "other"}})
    args["reserved"].write_bytes(b"new")
    with pytest.raises(ValueError, match="reservation"):
        periodical.Producer(**args)


def test_acquired_page_restart_uses_the_original_feedback_and_cost(tmp_path, monkeypatch):
    path = tmp_path / "feedback.json"
    first = {"first": {"url_units": 2000, "seconds": 2, "urls": 2}}
    save(path, {"data_kind": KIND, "at": 9990, "data": first})
    producer, args, clock = setup(tmp_path, feedback=path)
    raw = page(document("other", collection=["second"]), document("winner", collection=["first"]))

    def request(url):
        return raw

    request.receipt = {"requests": 1, "bytes": len(raw)}

    def interrupt(*args, **kwargs):
        raise OSError("disk temporarily unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(periodical, "_ordered", interrupt)
        with pytest.raises(OSError, match="disk"):
            producer.tick(request, demand=1)
    with database(producer.path) as db:
        row = db.execute("SELECT * FROM searches").fetchone()
        assert row["state"] == "acquired" and row["sent"] == 0
        assert decode(row["cost"]) == request.receipt
        assert not db.execute("SELECT 1 FROM catalogue").fetchone()
    clock.now += 36000
    save(path, {"data_kind": KIND, "at": clock.now, "data": {"second": first["first"]}}, replace=True)
    restarted = periodical.Producer(**args)
    result = restarted.tick(lambda url: pytest.fail("already acquired"), demand=2)
    editions = emitted(restarted, result)
    assert [r["id"] for r in editions] == ["winner", "other"]
    assert all(r["fetched_at"] == 10000 for r in editions)
    with database(producer.path) as db:
        assert [tuple(r) for r in db.execute("SELECT state,added,sent FROM searches")] == [("ok", 2, 2)]


def test_malformed_catalogue_documents_fail_the_turn_not_the_next_page(tmp_path):
    producer, _, clock = setup(tmp_path)
    bad = page(document(collection=[{}]))
    with pytest.raises(periodical.InvalidResponse, match="documents"):
        producer.tick(lambda url: bad, demand=3)
    with database(producer.path) as db:
        assert db.execute("SELECT state FROM searches").fetchone()[0] == "invalid_response"
    clock.now += 8000
    result = producer.tick(lambda url: page(document()), demand=1)
    assert result["created"] == 1


def test_frontier_preserves_additional_query_witnesses_without_new_work(tmp_path):
    from creeperman.d140.frontier import Frontier

    nodes = {name: ["periodical"] for name in ("azure", "aws", "sy2")}
    frontier = Frontier(tmp_path / "frontier", workers=nodes, consumer_id="windows", data_kind=KIND,
                        providers={"ia": {"hosts": ["archive.org"], "window_seconds": 3600, "interval_s": 1,
                                          "requests": 30, "bytes": 60*MIB}})
    producer, _, _ = setup(tmp_path / "first")
    issued = producer.tick(lambda link: page(document(), document("another")), demand=2)
    files = (producer.directory / issued["feed"]).read_bytes().splitlines()
    entries = {row["source"]["edition"]["id"]: row for row in map(decode, files)}
    assert set(entries) == {"issue-1999", "another"}
    for entry in entries.values():
        # Direct synthetic admission only. The continuous source operator's
        # network gate stays closed; it must not accept fixture HTTP tasks.
        with pytest.raises(ValueError, match="not enabled"):
            supply.prepare(frontier, entry, "separate_quota", periodical_pages=producer.pages)
        with pytest.raises(ValueError, match="page directory"):
            frontier.enqueue(**entry)
        assert len(frontier.enqueue(**entry, periodical_pages=producer.pages)["created"]) == 1

    # The item is already known. A distinct valid page still contributes
    # an independently verifiable locator without spending a second grant.
    other = tmp_path / "second"
    source = witness(other)
    repeated = frontier.enqueue(source, **OPTIONS, input_max_bytes=5*MIB, periodical_pages=other / "pages")
    assert repeated["existing"] and not repeated["created"]
    # The same item URL is insufficient to ignore a conflicting promised file.
    with pytest.raises(ValueError, match="conflicting task description"):
        frontier.enqueue({**source, "input": {"bytes": 3000, "sha256": "c"*64}}, **OPTIONS,
                         periodical_pages=other / "pages")
    with database(frontier.path) as db:
        assert not db.execute("SELECT 1 FROM attempts").fetchone()
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM source_witnesses").fetchone()[0] == 3
        assert all(decode(row[0])["input"] == {"sha256": None, "bytes": None}
                   for row in db.execute("SELECT description FROM tasks"))


@pytest.mark.parametrize("topic", ("wide71-mixed", "guide74-guide", "yield75-directories",
                                   "program76-programs", "returns106-alumni", "ordinary"))
def test_legacy_ordering_branches_match_fixed_page(tmp_path, topic):
    producer, _, _ = setup(tmp_path)
    old = periodical.generator(clock=lambda: 10000)
    old.P = tmp_path
    link = old.url(old.CONSTRAINT + "collection:fixture-news", 1)
    docs = [document(f"edition{i}", collection=[("alpha", "beta", "greekgovernmentgazette")[i % 3]],
                     title=("Travel", "Club", "Resource directory", "Summer program", "Guide")[i % 5] + f" {i}")
            for i in range(30)]
    raw = page(*docs)
    scores = {"alpha": 3, "beta": 2, "greekgovernmentgazette": 1}
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(old.SCHEMA)
        with db:
            db.execute("INSERT INTO searches(id,at,topic,url,state) VALUES(1,10000,?,?,'started')",
                       (topic, link))
        old.publish(db, 1, link, raw, time.monotonic(), producer.seed, scores)
        expected = db.execute(f"SELECT {old.COLS} FROM editions ORDER BY seq").fetchall()
    with database(producer.path) as db:
        ordered, _, _ = periodical._ordered(producer.program, db, raw, link, topic, scores, {})
        assert ordered == expected


def test_measured_input_and_daily_feedback_are_replayable(tmp_path):
    key = "4"*64
    part = [40, 36, 16, 240000, 10000]
    cohorts = {key: [[x*2 for x in part], part, part]}
    old = periodical.generator()
    query = old.CONSTRAINT + "collection:synthetic"
    frozen = legacy(tmp_path, parent=(key, "ordinary", old.url(query, 1)))
    feedback = tmp_path / "feedback.json"
    save(feedback, {"at": 1, "data_kind": KIND, "data": {"old": {"seconds": 3, "url_units": 200}}})
    producer, _, clock = setup(tmp_path, history=frozen, cohorts=cohorts, feedback=feedback)
    clock.now = 86401

    def get(link):
        assert link == old.url(query, 2)
        return page(document("child"), start=2500)

    result = producer.tick(get, demand=1, stock={"fixture-news": 3})
    assert result["topic"] == "gain112-" + key[:12]
    with database(producer.path) as db:
        features = decode(db.execute("""SELECT features FROM searches s JOIN decisions d
            ON s.decision=d.digest WHERE s.id=3""").fetchone()[0])
        assert features["live"] == {} and features["stock"] == {"fixture-news": 3}
        bound = db.execute("SELECT samples FROM measured_cohorts WHERE digest=?", (features["cohorts"],)).fetchone()
        assert decode(bound[0]) == cohorts


def test_ambiguous_format_and_restricted_collections_do_not_pass_admission(tmp_path):
    producer, _, _ = setup(tmp_path)
    raw = page(document("wrong-format", format="OtherDjVuTXT"),
               document("restricted", collection=["InLibrary"]),
               document("micro", collection=["sim_microfilm"]),
               document("common-crawl-example"),
               document("restricted-collection", collection=["commoncrawl"]),
               document("blocked-content", title="Common Crawl content"),
               document("display", format="DjVuTXT"))
    result = producer.tick(lambda url: raw, demand=7)
    assert [row["id"] for row in emitted(producer, result)] == ["display"]
    assert result["diagnostics"]["other_exclusions"] == 6
