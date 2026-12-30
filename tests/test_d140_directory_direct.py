"""Only permit editions with a per-entry route into the private review lane."""
from concurrent.futures import ThreadPoolExecutor
import pytest
from creeperman.d140 import directory_feed as feed, directory_editions, historical_review
from test_d140_directory_feed import EDUCATION, setup


def test_exact_review_roots_and_edition_routes():
    assert feed.review_root("watchreviews") and feed.review_root("dlibyear99")
    assert not feed.review_root("tidbits")
    assert not feed.review_root("watchnews")
    assert not feed.review_root("learned-"+"f"*64)
    assert feed.review_root(feed._BOTANY_KEY)
    entry = dict(url="https://www.ou.edu/cas/botany-micro/bot-linx/jan01.shtml")
    assert feed.review_item("botany",entry)
    assert not feed.review_item("arsvi",entry)
    assert not feed.review_item("botany",dict(url=feed.INDEXES["botany"]))
    assert not feed.review_item("botany",dict(entry, origin_family="datedarchive"))
    assert not feed.review_item("botany",dict(url="https://www.ou.edu/other"))
    assert directory_editions.AUTHORITY.keys() == {"webwatch"} | {
        family for family, parser in historical_review.PARSERS.items()
        if historical_review.ROUTES[parser.RECIPE][0] == "A5"
    }


def test_restricted_feed_does_not_register_generic_articles(tmp_path):
    hub,worker,_ = setup(tmp_path)
    worker.close()
    owner=feed.Feed(hub,tmp_path/"editions",providers={"education":"education","lsm":"lsm"},
                    review_only=True)
    assert list(owner.indexes)==["education"]
    items=feed.candidates("education",EDUCATION)
    owner.pending["education"]=[dict(items[0],origin_family="datedarchive"),items[1]]
    with ThreadPoolExecutor(1) as pool:
        assert owner.tick(pool)["created"]["education"]==1
    with pytest.raises(ValueError):
        feed.Feed(hub,tmp_path/"other",providers={"education":"education"},review_only="false")


def test_empty_stream_cannot_be_promoted():
    with pytest.raises(ValueError):
        directory_editions._stream([])


def test_per_year_cost_and_filters(monkeypatch):
    from types import SimpleNamespace
    from creeperman import source_review

    de = directory_editions
    url = "https://example.org/reviews"
    pin = "a"*64
    task = dict(provider="example", source_url=url, data_kind="recorded", origin_family="birzeit")
    item = dict(job="j", version="v", parser=dict(result={}),
                task=dict(source_id="s", input=dict(sha256=pin, bytes=1), d140=dict(task=task)))
    receipt = dict(provider="example", url=url, sha256=pin, bytes=1, attempt_id="receipt")
    index = SimpleNamespace(verify_sources=lambda: None, contains=lambda y, h: h == "old.org")
    context = SimpleNamespace(index=index, binding=dict(id="authority"), data_kind="recorded",
                              policy_sha256=pin, rule_version="test")
    proposals, refs = [], {}
    for n, (year, host) in enumerate(((1998, "a.org"), (1999, "a.org"), (1998, "a.org"),
                                      (1998, "old.org"), (1998, "prior.org"), (1998, "ambiguous.org")), 1):
        ref = "https://" + host + "/"
        selector = dict(locator="document", position=[n, 0], hostname=host, reference=ref)
        witness = dict(recipe=historical_review.PARSERS["birzeit"].RECIPE, source_url=url, input_sha256=pin,
                       listing="Listing", date_basis="editorial date", edition=str(year), entry_location=str(n),
                       original_url=ref, hostname=host)
        proposals.append(dict(year=year, selector=selector, witness=witness))
        refs[source_review._entry_selector_key(selector)] = [(0, n, pin)] * (2 if n == 6 else 1)
    monkeypatch.setattr(de, "_stream", lambda _: ([], refs))
    monkeypatch.setattr(historical_review, "proposals", lambda *_: proposals)
    monkeypatch.setattr(de.edition_awards, "decisions", lambda item, plan, *args: plan["entries"])
    clock = iter([0, 18_000_000, 19_000_000, 21_000_000, 22_000_000, 23_000_000])
    monkeypatch.setattr(de, "time", SimpleNamespace(perf_counter_ns=lambda: next(clock)))
    plans, stats = de.compile_plans([item], b"x", context, pin, {(1998, "prior.org")},
                                    reviewer="test", receipt=receipt)
    assert stats == dict(matched=6, proposed=2, duplicate=1, baseline=1, accepted=1, ambiguous=1)
    assert [p["spec"]["edition_year"] for p in plans] == [1998, 1999]
    assert [p["review_cost"]["wall_millis"] for p in plans] == [11, 10]


def test_replay_needs_exact_receipt_and_on_time_response():
    from base64 import b64encode
    import hashlib
    import sqlite3
    from contextlib import closing
    from creeperman.d140 import directory_replay as replay
    from creeperman.d140.common import fingerprint

    item = dict(url="https://example.org/directory", content=b64encode(b"abc"), attempt_id="attempt")
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
            CREATE TABLE discovery_attempts(attempt_id, provider, lane, node_id, reason, reported, expires, url_sha256);
            CREATE TABLE discovery_responses(attempt_id, bytes, sha256);
        """)
        db.execute("INSERT INTO discovery_attempts VALUES ('attempt','example','pages','seeder',"
                   "'directory_index_received',1,2,?)", (fingerprint(item["url"]),))
        db.execute("INSERT INTO discovery_responses VALUES ('attempt',3,?)", (hashlib.sha256(b"abc").hexdigest(),))
        assert replay.verified_page(db, item)[0] == b"abc"
        for tampered in (dict(item, url=item["url"]+"2"), dict(item, content=b64encode(b"xyz"))):
            with pytest.raises(ValueError):
                replay.verified_page(db, tampered)
        db.execute("UPDATE discovery_attempts SET reported=expires")
        with pytest.raises(ValueError):
            replay.verified_page(db, item)
