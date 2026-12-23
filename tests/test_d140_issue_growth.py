"""No HTTP. D112 fixture pages and a tiny self-contained legacy ledger."""
import hashlib
import sqlite3
import zlib
from contextlib import closing
from datetime import datetime, timezone

import pytest
from d140_periodical_support import document, page

from creeperman.d140 import issue_growth as growth
from creeperman.d140 import issue_growth_history as history
from creeperman.d140 import issue_growth_review as review
from creeperman.d140 import periodical, periodical_history, periodical_lists
from creeperman.d140.common import wire


@pytest.mark.parametrize("title,category", [
    ("Boardwatch Directory Of Internet Service Providers July August 1997", "isp-directory"),
    ("ISP Directory", "isp-directory"),
    ("Missouri State Government Web Guide.", "regional-directory"),
    ("Local Internet Yellow Pages", "regional-directory"),
    ("Public Safety and Emergency Response Internet Research Directory", "web-directory"),
    ("Catalogue of Internet Sites Relevant to Mental Health in Schools", "web-directory"),
    ("1001 Best Internet Sites for Educators", "subject-directory"),
    ("The Best Web Sites for Teachers.", "subject-directory"),
    ("ERIC ED1234: Internet Resources for Latin America.", "resource-list"),
    ("Internet Resources: ELT, Linguistics, and Communication.", "resource-list"),
    ("地方网站目录", "web-directory"),
    ("Annuaire Internet", "web-directory"),
    ("A Learner's Internet Guide", "web-guide"),
    ("A directory of schools", None),
    ("A study of internet providers", None),
    ("An Introduction to Web Programming", None),
    ("Citing Internet Addresses: A How-To Guide", None),
    ("Online Directory Services with LDAP", None),
    ("Internet-based resources in health", None),
    ("NASA program reports", None),
])
def test_title_prior_only(title, category):
    assert growth.classify("micro_12345", title) == category


def test_raw_series_or_query_not_a_title():
    opaque = dict(id="micro_1234", series="web-directory", topic="isp-directory", alias="b"*32)
    assert growth.hint(opaque) is None
    assert growth.hint(opaque, {"b"*32: "not-an-allowed-category"}) is None
    assert growth.hint(dict(id="boardwatch-directory-of-internet-service-providers")) == ("A2", "isp-directory")
    assert growth.hint(dict(id="powerplaymagazine-1997-03")) == ("A4", "rated-sites")
    assert growth.hint(dict(id="publicsafetyandemergencyresponseinternetresearchdirectory")) == (
        "A4", "web-directory")


def test_order_retains_d112_exclusions_and_verifiable_descriptor(tmp_path):
    prog = periodical.generator()
    topic, query = next(growth.trials(prog))
    link = prog.url(query, 1)
    docs = [document("news"), document("second"), document("micro_123", title="ISP Directory"),
            document("guide", title="Best Web Sites for Teachers"),
            document("reserved", title="ISP Directory"),
            document("private", title="ISP Directory", **{"access-restricted-item": True}),
            document("bad-date", title="ISP Directory", year=2003)]
    raw = page(*docs)
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(periodical_history.SCHEMA)
        db.execute("INSERT INTO reserved VALUES(?)", (prog.tag("reserved"),))
        selected, loaded, _ = periodical._ordered(prog, db, raw, link, topic, {}, {})
    result = growth.prioritize(selected, loaded)
    assert sorted(result) == sorted(selected)
    assert [r[0] for r in result[:2]] == ["micro_123", "guide"]
    assert result[2:] == [r for r in selected if r[0] in ("news", "second")]
    proof = periodical.record_page(tmp_path, raw, kind="synthetic_fixture", topic=topic, url=link, fetched_at=123)
    aliases = growth.aliases(prog, selected, loaded)
    edition = periodical.validate_source(periodical.descriptor(result[0], proof), "synthetic_fixture", pages=tmp_path)
    assert growth.hint(edition, aliases) == ("A2", "isp-directory")
    loaded[2]["title"] = "Internet Directory"
    with pytest.raises(ValueError, match="title alias"):
        growth.aliases(prog, selected, loaded)


def test_discovery_controls_paging_and_new_topic_does_not_repeat_old_queries():
    prog = periodical.generator()
    trials = list(growth.trials(prog))
    assert len({q for _, q in trials}) == len(trials)
    for name, query in trials:
        assert name.startswith(growth.PREFIX)
        assert query.startswith(prog.CONSTRAINT)
        assert periodical._query_page(prog.url(query, 1)) == 1
    first, query = trials[0]
    ordinary = "d112-control", prog.url(prog.CONSTRAINT + "subject:news", 1)
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(periodical_history.SCHEMA)
        assert growth.choose(prog, db, ordinary, 1) == (first, prog.url(query, 1))
        assert not db.total_changes
        insert = "INSERT INTO searches(topic,url,state,received,found) VALUES(?,?,?,?,?)"
        db.execute(insert, (first, prog.url(query, 1).removesuffix("&page=1"), "ok", 2500, 7000))
        assert growth.choose(prog, db, ordinary, 1) == ordinary
        db.execute(insert, ("resume-d112-tail", ordinary[1], "ok", 1, 1))
        assert growth.choose(prog, db, ordinary, 2) == ordinary
        db.execute(insert, (*ordinary, "ok", 2, 2))
        assert growth.choose(prog, db, ordinary, 3) == (first, prog.url(query, 2))
        db.execute(insert, ("older-label", prog.url(query, 2), "OSError", None, None))
        assert growth.choose(prog, db, None, 4) == (trials[1][0], prog.url(trials[1][1], 1))
        for topic, q in trials[1:]:
            db.execute(insert, (topic, prog.url(q, 1), "ok", 0, 0))
        assert growth.choose(prog, db, None, 5) is None
        assert growth.choose(prog, db, ordinary, 5) == ordinary


def test_post_snapshot_additions_use_complete_daily_queries_without_repeats():
    prog = periodical.generator()
    now = int(datetime(2026, 12, 23, 12, tzinfo=timezone.utc).timestamp())
    additions = list(growth.addition_trials(prog, now))
    assert len(additions) == 11
    assert additions[0][0] == growth.PREFIX + "added-2026-12-22"
    assert additions[-1][0] == growth.PREFIX + "added-2026-12-12"
    assert not list(growth.addition_trials(prog, int(datetime(2026, 12, 12, tzinfo=timezone.utc).timestamp())))
    for topic, query in additions:
        assert "addeddate:[2026-12-" in query
        assert "collection:(computermagazines" in query and 'subject:("Computer magazines"' in query
        assert periodical._query_page(prog.url(query, 1)) == 1
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(periodical_history.SCHEMA)
        insert = "INSERT INTO searches(topic,url,state,received,found) VALUES(?,?,?,?,?)"
        for topic, query in growth.trials(prog):
            db.execute(insert, (topic, prog.url(query, 1), "ok", 0, 0))
        for topic, query in additions:
            assert growth.choose(prog, db, None, now) == (topic, prog.url(query, 1))
            db.execute(insert, (topic, prog.url(query, 1), "ok", 0, 0))
        assert growth.choose(prog, db, None, now) is None


def _add(path, item, *, title="ISP Directory", stamp="1998", year=1998, host="www.acme.com",
         version=2, token=None, change=None):
    with closing(sqlite3.connect(path)) as db, db:
        db.executescript("""
          CREATE TABLE IF NOT EXISTS issues(id TEXT PRIMARY KEY,meta BLOB,n INTEGER,sha TEXT,size INTEGER);
          CREATE TABLE IF NOT EXISTS observations(id TEXT,seq INTEGER,data BLOB,PRIMARY KEY(id,seq));
        """)
        file = "Demo_djvu.txt"
        ocr = dict(url=f"https://archive.org/download/{item}/{file}", sha256="1"*64, bytes=200)
        md = dict(url=f"https://archive.org/metadata/{item}", sha256="2"*64, bytes=100)
        (path.parent / f"{item}.meta.json").write_bytes(wire(md))
        (path.parent / f"{item}.ocr.json").write_bytes(wire(ocr))
        meta = dict(edition=item, year=year, field_date=stamp, date_locator="metadata.date",
                    source_file=file, date_url=md["url"], date_sha256=md["sha256"],
                    source_url=ocr["url"], sha256=ocr["sha256"], publication=title)
        row = dict(meta, hostname=host, byte_offset=5, locator=f"{file}:byte:5", role="literal_web_address",
                   raw_token=token or f"http://{host}", rule=f"literal-publication-v{version}")
        if version == 2:
            row.update(literal_url=f"http://{host}/path", context_sha256="3"*64)
        row.update(change or {})
        encoded = zlib.compress(wire(row), 1)
        db.execute("INSERT INTO issues VALUES(?,?,?,?,?)",
                   (item, wire(meta), 1, hashlib.sha256(encoded).hexdigest(), 300))
        db.execute("INSERT INTO observations VALUES(?,0,?)", (item, encoded))


class Baseline:
    def __init__(self, *entries):
        self.entries = entries

    def contains(self, year, hostname):
        return (year, hostname) in self.entries


def test_incremental_receipt_replay_and_recheck_coverage_without_reopening_originals(tmp_path):
    source, cache = tmp_path / "source.sqlite", tmp_path / "cache.sqlite"
    _add(source, "first", version=1)
    _add(source, "powerplaymagazine-1998-05", title="Power Play 1998 05", stamp="1998-05-00")
    _add(source, "other", host="other.org", stamp="1998-00-00", version=1)
    digest = hashlib.sha256(source.read_bytes()).digest()
    assert history.advance(cache, source, limit=1)["more"]
    advance = history.advance(cache, source, limit=2)
    assert not advance["more"] and advance["cursor"] == 3
    assert history.advance(cache, source)["delta"] == {}
    first = history.worklist(cache, Baseline(), set())
    assert first == history.worklist(cache, Baseline(), set())
    assert first["stats"]["duplicate_locations"] == 1 and first["stats"]["exact_host_years"] == 2
    known, old = first["issues"]
    assert known["recipe"] == periodical_lists.RECIPE and known["precision"] == "month"
    assert known["candidates"][0]["literal_url"] == "http://www.acme.com/path"
    assert not old["recipe"] and old["precision"] == "year"
    assert old["candidates"][0]["literal_url"] is None and old["candidates"][0]["raw_token"] == "http://other.org"
    assert not any(i["eligible_for_annual"] for i in first["issues"])
    assert not history.worklist(cache, Baseline((1998, "other.org")), {(1998, "www.acme.com")})["issues"]
    assert not history.worklist(cache, Baseline(), {(1998, "other.org")}, covered={(1998, "www.acme.com")})["issues"]
    assert hashlib.sha256(source.read_bytes()).digest() == digest
    _add(source, "next", stamp="1999-08-10", year=1999)
    assert history.advance(cache, source)["delta"]["scanned"] == 1
    assert history.worklist(cache, Baseline(), set())["stats"]["exact_host_years"] == 3


def test_no_guessed_year_url_or_promoted_mention(tmp_path):
    source, cache = tmp_path / "source.sqlite", tmp_path / "cache.sqlite"
    for i, kwargs in enumerate([
        dict(stamp="1998-02-29"), dict(stamp="1999"), dict(stamp="1998-00-01"),
        dict(stamp="1998-00"), dict(title="ISP directory 2001"), dict(token="www.acme.com"),
        dict(token="ftp://www.acme.com"), dict(host="www.com"), dict(change={"byte_offset": 201}),
        dict(change={"literal_url": "http://www.other.org"}), dict(change={"role": "address_domain_only"}),
        dict(change={"repair": "joined"}), dict(title="Readers' letters"),
    ]):
        _add(source, f"item-{i}", **kwargs)
    _add(source, "missing")
    (tmp_path / "missing.ocr.json").write_text('{"url":"bad"}', encoding="utf8")
    history.advance(cache, source)
    assert history.worklist(cache, Baseline(), set())["issues"] == []


def test_source_snapshot_and_atomic_progress_guard(tmp_path):
    source, cache = tmp_path / "source.sqlite", tmp_path / "cache.sqlite"
    _add(source, "one")
    with pytest.raises(ValueError, match="separate"):
        history.advance(source, source)
    with closing(sqlite3.connect(source)) as db, db:
        db.execute("UPDATE issues SET sha=?", ("0"*64,))
    with pytest.raises(ValueError, match="issue receipt"):
        history.advance(cache, source)
    assert history.worklist(cache, Baseline(), set())["cursor"] == 0
    with closing(sqlite3.connect(source)) as db, db:
        compressed = db.execute("SELECT data FROM observations").fetchone()[0]
        db.execute("UPDATE issues SET sha=?", (hashlib.sha256(compressed).hexdigest(),))
    assert history.advance(cache, source)["cursor"] == 1
    with closing(sqlite3.connect(source)) as db, db:
        db.execute("UPDATE issues SET id='changed'")
    with pytest.raises(ValueError, match="changed issue history"):
        history.advance(cache, source)


def _packet(root, *, duplicate=False, repair=False):
    from test_d140_periodical_lists import EDITION, URL, fixture

    md, body, record = fixture()
    edition = dict(EDITION, query_sha256="7"*64, doc_index=12, series="powerplaymagazine")
    record["ocr"].update(catalogue_sha256=edition["query_sha256"],
                         catalogue_row=edition["doc_index"], series=edition["series"])
    if repair:
        record["ocr"].update(repair="joined")
    original = dict(bytes=len(body), sha256=hashlib.sha256(body).hexdigest())
    base = dict(source_url=URL, input=original)
    raw = wire(dict(base, record_type="observation", record=record)) + b"\n"
    segment = wire(dict(base, record_type="rejection")) + b"\n" + raw * (2 if duplicate else 1)
    path = root / "segment.jsonl"
    path.write_bytes(segment)
    parser = dict(sha256=hashlib.sha256(segment).hexdigest(), bytes=len(segment))
    manifest = dict(batch_id="4"*64, binding=dict(input=original, url=URL), record_start=99,
                    segment=parser, record_count=3 if duplicate else 2)
    task = dict(base, source_id="ia:" + edition["id"], format="text", origin_family="ia_periodical",
                d140=dict(task=dict(format="periodical", edition=edition), manifest=manifest))
    item = dict(job_state="parsed", job=manifest["batch_id"], version="5"*64,
                task=task, parser=dict(result=parser), parser_cache={"path": str(path)})
    return item, md, body, raw


def test_approved_layout_draft_binds_exact_segment_row_without_ledger_admission(tmp_path):
    from creeperman.d140 import edition_awards

    item, md, body, raw = _packet(tmp_path)
    report = review.draft(item, md, body, index=Baseline(), prior=set())
    assert report["needs"] == "operator_review" and report["schema"] != edition_awards.SCHEMA
    assert not report["eligible_for_annual"] and report["spec"]["profile"] == "reviewed_directory"
    [entry] = report["entries"]
    assert entry["line"] == 2 and entry["row_sha256"] == hashlib.sha256(raw).hexdigest()
    assert entry["year"] == 1998 and entry["witness"]["listing"] == "Acme"
    known = review.draft(item, md, body, index=Baseline(), prior={(1998, "www.acme.com")})
    assert not known["entries"] and known["spec"] is None and known["known"] == 1
    with pytest.raises(ValueError, match="wrong OCR body"):
        review.draft(item, md, body + b"\n", index=Baseline(), prior=set())
    with (tmp_path / "segment.jsonl").open("ab") as stream:
        stream.write(raw)
    with pytest.raises(ValueError, match="changed retained parser segment"):
        review.draft(item, md, body, index=Baseline(), prior=set())


@pytest.mark.parametrize("opts", [{"duplicate": True}, {"repair": True}])
def test_ambiguous_or_repaired_ocr_cannot_be_a_directory_entry(tmp_path, opts):
    item, md, body, _ = _packet(tmp_path, **opts)
    report = review.draft(item, md, body, index=Baseline(), prior=set())
    assert report["spec"] is None and not report["entries"] and report["gaps"]


def test_isp_title_alone_does_not_authorize_the_power_play_rule(tmp_path):
    item, _, body, _ = _packet(tmp_path)
    item["task"]["d140"]["task"]["edition"]["id"] = "isp-directory-1998"
    md = wire({"metadata": {"identifier": "isp-directory-1998", "title": "ISP Directory"}})
    report = review.draft(item, md, body, index=Baseline(), prior=set())
    assert report["needs"] == "review_editorial_layout" and not report["entries"] and report["spec"] is None
