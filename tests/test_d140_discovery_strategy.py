"""Trusted search handoff, service-level feedback and hash-only replay suppression."""
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256

import pytest

pytest.importorskip("zstandard")

from creeperman.d140 import directory_feed as feed, directory_growth, directory_yield, source_tree
from creeperman.d140.common import database, decode, save
from d140_support import responses
from test_d140_directory_feed import RULES, setup
from test_d140_directory_growth_feed import ARCHIVE, BASE, ISSUE, OTHER, PAST, config, profile, stats


def catalogs(tmp_path, *rows):
    path = tmp_path/"sources.json"
    save(path, dict(schema="d140.directory-catalogs.v1", sources=list(rows)), replace=True)
    return path


def article(**overrides):
    return dict(provider="education", url=ISSUE, strategy="review",
                document={**dict(published="1999-04-30", title="Internet reviews",
                                 locator="College newsletter April 1999, section 2"), **overrides})


@pytest.mark.parametrize("invalid", [
    article(published="1999-02-29"), article(published="2002"), article(locator=" "),
    article(expand=True), dict(article(), strategy="unknown"), dict(article(), url=OTHER),
])
def test_search_catalog_validates_scope_and_evidence(tmp_path, invalid):
    hub, worker, _ = setup(tmp_path)
    worker.close()
    tags = {}
    with pytest.raises(ValueError):
        directory_growth.catalogs(catalogs(tmp_path, article(), invalid), hub, ["education"], set(), strategies=tags)
    assert not tags


def test_reviewed_original_wins_over_directory_link_and_pays_only_as_original(tmp_path):
    hub, worker, _ = setup(tmp_path)
    path = tmp_path/"profile.json"
    profile(path, ISSUE)
    cfg = dict(config(path), catalogs=catalogs(tmp_path, article()))
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=cfg, acquire=True, opener=responses())
    page, = owner.indexes
    assert page.startswith("document-")
    assert feed.index_url(hub, page) is None and feed.remaining_hops(owner.indexes[page]) == 0
    with ThreadPoolExecutor(1) as pool:
        assert owner.once(pool)["created"] == {page: 1}
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()
        task = decode(db.execute("SELECT description FROM tasks").fetchone()[0])
        assert task["source_url"] == ISSUE and source_tree.classify(task).year is None
    worker.opener = responses(RULES, (200, {}, b"<html>Reviewed web sites</html>"))
    assert worker.tick()["state"] == "complete"
    worker.close()
    profile(path, ISSUE, seen=[ISSUE], measures={"education": stats(1)})
    owner._refresh()
    assert not owner.indexes and owner.feedback["review"]["supplied"] == 1


def test_excluded_digest_blocks_both_approved_and_extracted_original(tmp_path):
    hub, worker, _ = setup(tmp_path)
    path = tmp_path/"profile.json"
    profile(path, BASE)
    cfg = dict(config(path), catalogs=catalogs(tmp_path, article()))
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=cfg, acquire=True,
                      exclude_sha256=[sha256(ISSUE.encode()).hexdigest()], opener=responses(RULES, (200, {}, ARCHIVE)))
    with ThreadPoolExecutor(1) as pool:
        result = owner.once(pool)
    assert sum(result["created"].values()) == 1
    with database(hub.path) as db:
        task = decode(db.execute("SELECT description FROM tasks").fetchone()[0])
        assert task["source_url"] == PAST
    worker.close()


def test_exploration_uses_independent_deliveries_and_includes_unsuccessful_requests():
    tags = dict(a="review", b="review", c="serial", d="directory")
    dry = dict(objects=0, failures=1, requests=3, bytes=50, seconds=3, distinct_pairs=0)
    totals = dict(a=stats(3), b=dry, c=stats(3))
    feedback = directory_yield.feedback(tags, totals)
    assert feedback["directory"]["score"] == .5 and feedback["review"]["supplied"] == 1
    assert feedback["review"]["tested"] == 2 and feedback["review"]["requests"] == 11
    assert feedback["serial"]["score"] > feedback["directory"]["score"] > feedback["review"]["score"]
    assert directory_yield.explore(["b", "a", "c", "d"], tags, feedback) == ["c", "d", "b", "a"]
    totals["c"] = dry
    changed = directory_yield.feedback(tags, totals)
    assert directory_yield.explore(["c", "b", "d"], tags, changed) == ["d", "b", "c"]


def test_netcontrol_inherits_only_the_publishers_collection_claim():
    from creeperman.d140 import netcontrol
    from types import SimpleNamespace

    page = b"""<title>English reviews | NetControl</title><h1>2 reviews in English</h1>
    <p>Short notes on the sites we liked, written in the 1990s. Each one keeps the page as it was then.</p>
    <a href="/english/ar15.shtml">Item</a><a href="/english/100.shtml">Another</a>
    <a href="https://example.org/english/3.shtml">Unrelated</a>"""
    rows = netcontrol.candidates(netcontrol.ROOT, page)
    assert len(rows) == 2 and all("year" not in r and "years" not in r for r in rows)
    for variant in (b"<base href='/'>"+page, page.replace(b"2 reviews", b"3 reviews"),
                    page.replace(b"1990s", b"2000s"), page.replace(b"/ar15", b"/../ar15")):
        assert not netcontrol.candidates(netcontrol.ROOT, variant)
    hub = SimpleNamespace(directory_registry=None, prepare=lambda source, **kw: source)
    semantics = feed.prepare(hub, "datedarchive", "publisher", rows[0])["source_semantics"]
    assert semantics["selection_basis"] == "catalog" and not semantics["historical_year_verified"]
    assert semantics["catalog_binding"]["subject_url"] == netcontrol.ROOT
    assert semantics["assertions"][0]["start_year"] == 1990


def test_search_planner_tracks_receipt_changes_and_latency_without_repeating(tmp_path):
    from creeperman.d140.directory_search import Planner
    planner = Planner(tmp_path)
    score = dict(serial={"score": .8}, review={"score": .4}, directory={"score": .3})
    forecast = dict(strategy=score, independent_needed=1)
    first = planner.publish(forecast)
    assert first["strategy"] == "serial" and planner.publish(forecast) == first
    assert decode(planner.path.read_bytes())["query"] == first["query"]
    save(planner.history, {"searches": [dict(**first, elapsed_s=8.)]})
    assert planner.publish(dict(strategy=score, forecast_rate_s=1., fallback_capacity=8))["state"] == "covered"
    low = planner.publish(dict(strategy=score, forecast_rate_s=1.1, fallback_capacity=8))
    assert low["reason"] == "search_latency" and low["strategy"] == "review"
    score["directory"]["score"] = .95
    assert planner.publish(forecast)["strategy"] == "directory"
    save(planner.history, {"searches": [{"strategy": "directory"}]}, replace=True)
    assert planner.publish(forecast)["state"] == "invalid_history"
    assert planner.publish(forecast)["state"] == "invalid_history"


def test_paid_sibling_is_witnessed_inherits_its_service_and_is_withdrawn(tmp_path, monkeypatch):
    from creeperman.d140 import serial_calendar
    from test_d140_directory_growth_feed import SECOND, key

    hub, worker, _ = setup(tmp_path)
    path = tmp_path/"profile.json"
    profile(path)
    signed = catalogs(tmp_path, dict(provider="education", url=BASE, strategy="serial"))
    cfg = dict(config(path), catalogs=signed)
    parent = f'<a href="{SECOND}">Other issues</a>'.encode()
    monkeypatch.setattr(serial_calendar, "ROOTS", {BASE, SECOND})
    monkeypatch.setattr(serial_calendar, "siblings", lambda url, body: [SECOND] if body == parent else [])
    monkeypatch.setattr(serial_calendar, "candidates", lambda url, body: [] if url == BASE else [
        dict(url=ISSUE, year=1999, index=SECOND, rank=2)])
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=cfg, acquire=True,
                      opener=responses(RULES, (200, {}, parent), RULES, (200, {}, ARCHIVE)))
    with ThreadPoolExecutor(1) as pool:
        result = owner.once(pool)
    assert result["created"][key(SECOND)] == 1
    assert owner.witnesses[key(SECOND)]["index_sha256"] == sha256(parent).hexdigest()
    assert owner.indexes[key(SECOND)].provider == "education"
    assert owner.learned_roots[key(SECOND)] == key(BASE)
    assert owner.feedback["serial"]["tested"] == 0
    catalogs(tmp_path)
    owner._refresh()
    assert not owner.indexes and not owner.feedback
    worker.close()


@pytest.mark.parametrize("label", ["WWW-Tipp der Woche", "Surftipps", "Links van de week", "網站評介",
                                   "La Crónica de internet", "Web site reviews", "好站票選"])
def test_review_column_label_discovers_a_lead_without_qualifying_the_target(label):
    assert directory_growth.signal("https://example.org/index.html", label) == "editorial"


def test_printed_month_list_and_story_in_native_encoding():
    from creeperman.d140 import pcwatch_calendar as pc

    body = """<title>back no.</title><h3>PC WATCHバックナンバー一覧</h3>
    <h3>'97年</h3><a href="9712.htm">12月</a><a href="9701.htm">2月</a>
    <a href="9812.htm">12月</a><a href="9702.htm" hidden>2月</a>"""
    url = "https://pc.watch.impress.co.jp/docs/article/backno/9712.htm"
    assert pc.parse(pc.ROOT, body.encode("cp932")) == ([], [url])
    month = """<title>back no.9712</title><h3>97年12月のニュース一覧</h3>
    ■12月25日(木)<a href="../971225/special.htm">サイト評</a>
    <a href="../971226/early.htm">Other date</a>
    <a href="https://other.example.org/docs/article/971225/title.htm">Wrong host</a>
    ■12月32日<a href="../971225/day.htm">Invalid date section</a>"""
    raw = month.encode("cp932")
    (row,), children = pc.parse(url, raw)
    assert not children and row["rank"] == 3 and row["index_sha256"] == sha256(raw).hexdigest()
    assert row["published"] == "1997-12-25" and row["url"].endswith("/971225/special.htm")
    for bad in ('<base href="/">', '<meta http-equiv="refresh" content="0">'):
        assert pc.parse(url, bad.encode()+raw) == ([], [])
    for before, after in (("(木)", "(金)"), ("no.9712", "no.9812"), ("97年", "1999年"),
                          ("../971225/special", "../971226/special")):
        assert pc.parse(url, month.replace(before, after).encode()) == ([], [])


def test_date_named_editorial_calendar_precedes_generic_list_archive(tmp_path):
    from test_d140_directory_registry import approve, entry, pair

    _, _, hub = pair(tmp_path)
    approve(tmp_path/"registry.json", bump=entry("bump.net"))
    url = "https://bump.net/archives/2001/"
    raw = """<title>2001 · Bump Dot Net For the People</title>
    <li class="arc-list__item"><time datetime="2001-01-02" class="arc-list__date">Jan 2</time>
    <a class="arc-list__link" href="/2001/01/02/story.html">New website</a></li>"""
    handoff = catalogs(tmp_path, dict(provider="bump", url=url, strategy="serial"))
    owner = feed.Feed(hub, tmp_path/"indexes", providers={}, growth=dict(config(tmp_path/"profile.json"),
                      catalogs=handoff), acquire=True, opener=responses(RULES, (200, {}, raw.encode())))
    assert feed.remaining_hops(next(iter(owner.indexes.values()))) == 1
    with ThreadPoolExecutor(1) as pool:
        assert sum(owner.once(pool)["created"].values()) == 1
    with database(hub.path) as db:
        task = decode(db.execute("SELECT description FROM tasks").fetchone()[0])
    assert task["source_url"] == "https://bump.net/2001/01/02/story.html"
    assert task["origin_family"] == "datedarchive"
    with database(hub.path) as db:
        assert db.execute("SELECT priority FROM tasks").fetchone()[0] == 3


def test_evolt_secondary_coverage_is_explicit_and_cannot_replace_native_reviews():
    from types import SimpleNamespace
    from creeperman.d140 import site_awards

    root = site_awards.ROOTS["evolt"]
    article = """<div class="node">
      <div class="postinfo">02 June 1999, in <a href="/categories/Articles">Articles</a></div>
      <h2><a href="/node/200" title="Weekly news">Weekly news</a></h2>
      <div class="node-summary">Notes. <a href="/node/200">Read more »</a></div>
      </div>"""
    review = article.replace("Weekly news", "Australian Internet Awards").replace("node/200", "web_sites").replace("Articles", "News")
    body = ('<title>article archive | evolt.org</title>'+review+article).encode()
    index = SimpleNamespace(url=root, provider="journal")
    owner = SimpleNamespace(strategies={}, hub=SimpleNamespace(), page_sizes={}, indexes={})
    native, _ = feed.Feed._guide(owner, "evolt", index, body)
    owner.strategies["journal"] = "serial"
    all_rows, _ = feed.Feed._guide(owner, "evolt", index, body)
    assert len(native) == 1 and len(all_rows) == 2
    assert all_rows[0] == native[0] and native[0]["url"].endswith("/web_sites")
    assert all_rows[1]["origin_family"] == "datedarchive" and all_rows[1]["rank"] < native[0]["rank"]


def test_public_rule_kit_loads_on_an_empty_frontier_without_fetching(tmp_path):
    from pathlib import Path
    from shutil import copytree
    from creeperman.d140 import cli
    from urllib.parse import urlsplit

    fixture = Path(__file__).resolve().parents[1]/"docs/operations/D140_RULE_SUPPLY_20261228"
    root = copytree(fixture, tmp_path/"fresh")
    node = cli.Node(root/"frontier.json")
    hub = node.frontier()
    cfg = dict(node.values["directory_feed"])
    for field in ("catalogs", "profile"):
        cfg["growth"][field] = node.path(cfg["growth"][field])
    owner = feed.Feed(hub, node.path(cfg.pop("root")), **cfg, acquire=True, opener=responses())
    assert not owner.catalog_error and not owner.registry_error
    entries = decode((root/"growth/catalogs.json").read_bytes())["sources"]
    assert set(owner.strategies.values()) == {"directory", "review", "serial"}
    assert {i.url for i in owner.indexes.values()} == {r["url"] for r in entries}
    assert set(owner.standby) == set(owner.strategies)
    assert all(urlsplit(i.url).hostname in hub.providers[i.provider]["hosts"] for i in owner.indexes.values())
    with database(hub.path) as db:
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()
        assert not db.execute("SELECT 1 FROM tasks").fetchone()


def test_fast_misses_do_not_shorten_the_measured_lead_to_actual_delivery():
    from creeperman.d140.directory_search import choose

    history = [dict(strategy="serial", query=str(i), elapsed_s=.3) for i in range(25)]
    history[1]["delivery_s"] = 38
    result = choose(dict(fallback_capacity=20, forecast_rate_s=1.), history)
    assert result["delivery_p90_s"] == 38 and result["search_p90_s"] == .3
    assert result["reason"] == "search_latency"
    assert choose(dict(fallback_capacity=38, forecast_rate_s=1.), history) is None


def test_pre_review_service_ranking_uses_successes_in_addition_to_cost():
    high = dict(stats(0), objects=1000, requests=1050, bytes=500000, seconds=500.)
    weak = dict(stats(0), objects=1, failures=4)
    data = {"busy": high, "poor": weak}
    names = ["poor", "cold", "busy"]
    assert directory_yield.rank(names, data, delivery=True) == ["busy", "cold", "poor"]


def test_resumed_search_continues_into_distinct_collections_without_repeating():
    from creeperman.d140.directory_search import choose, queries
    rows = queries()
    assert len({q for options in rows.values() for q in options}) == sum(map(len, rows.values()))
    history = [dict(strategy=tag, query=q, elapsed_s=.2)
               for tag, options in rows.items() for q in options[:72]]
    forecast = dict(independent_needed=1, strategy={"directory": {"score": .8}})
    next_search = choose(forecast, history)
    assert next_search["strategy"] == "directory" and "学校" in next_search["query"]
    assert next_search["completed"] == 216 and next_search["query"] not in {q["query"] for q in history}
    history.extend(dict(strategy=tag, query=q, elapsed_s=.2)
                   for tag, options in rows.items() for q in options[72:])
    assert choose(forecast, history) == dict(state="queries_exhausted", completed=len(history))
