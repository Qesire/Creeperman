"""Real frontiers with tiny local historical indices and parser fixtures."""
from concurrent.futures import ThreadPoolExecutor, wait
import hashlib
import json

import pytest

pytest.importorskip("zstandard")

from creeperman import source_execution
from creeperman.d140 import directory_feed as feed, historical_indexes as hi, historical_review as review
from creeperman.d140 import issue_catalogs, material_routes, potential, source_tree
from creeperman.d140.common import MIB, database
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker
from test_d140_ncsa_directory import URL, issue, item


def subject(key):
    label = {"scoutse": "Science & Engineering", "scoutss": "Social Sciences",
             "scoutbe": "Business & Economics"}[key]
    return (f'<a href="/report/{key[-2:]}/2001/0606">The Scout Report for {label} - June 6, 2001</a>').encode()


PAGES = {
    "ariadne": (b'<title>Articles - Ariadne</title><meta name="citation_issn" content="1361-3200">'
                b'<h1>Articles</h1><h2>Issue 1</h2><ul class="toc"><li><h2>'
                b'<a href="/issue/1/elib">eLib Starts to Deliver</a></h2></li></ul>'),
    "lwn": (b'<title>LWN.net Archives</title><h1>Welcome to the LWN.net Archives!</h1><th>One Big Page</th>'
            b'<a href="/2001/1220/bigpage.php3">Thursday, December 20, 2001</a>'),
    "adminet": (b"<TITLE> AdmiNet - What's New - Archive </TITLE></TITLE>"
                b'<table><tr><th>1999</th><td><a href="new9901.html">Jan</a></td></tr></table>'),
    "arsvi": ('<title>関連ホームページ，等</title><h1>関連ホームページ，等</h1>※1999年登録分（1707）は'
              '<a href="01999.htm">別に掲載</a>').encode("cp932"),
    "birzeit": (b"<title>The Complete Guide to Palestine's Websites</title>"
                b'<body data-wayback-url="https://web.archive.org/web/20000815060916id_/http://www.birzeit.edu:80/links/">'
                b'CATEGORY INDEX: <a href="/sites/birzeit.edu/links/inc.html">Internet &amp; Computers</a></body>'),
    "botany": b'<p>1998: <a href="jul98.shtml">July</a></p>',
    "ncsa": (b'<title>Index of /realstuff/ncsa/whats_new-archive/1996/</title>'
             b'<a href="whats-new-9601.html">whats-new-9601.html</a>'),
    "stanford": b'<a href="2001/stan011214.html">2001 December 14</a>',
    "sparrow": b'Golden House-Sparrow<a href="2001.htm">2001</a>',
    "webwatch": (b'UKOLN - WebWatch - Reports UK Universities and Colleges institutional home pages'
                 b'<a href="report.html">Report</a>'),
    "labour": b'websites of the week from 1996-1997, <a href="labour22.html">click here</a>',
    "nadigest": b'<a href="v99n51.html">Digest for Monday, December 27, 1999</a>',
    "oxford": b'CTI Textual Studies<a href="may.htm">May \'99</a>',
    "gazette": (b'<a name="toc73">Issue #73 Table of Contents 2001</a>'
                b'<a href="issue73/lg_bytes.html">News Bytes</a>'),
    "tldp": b'v5.38, 7 March 1999<br>6. <a href="Commercial-HOWTO-6.html">Web</a>',
    **{key: (f'<option value="{feed.INDEXES[key]}" selected>{year}</option>'
             f'<a href="/press/press-releases/{slug}/">{title}</a>').encode()
       for key, (year, slug, title) in hi.WEBBY.items()},
    **{key: (f'<TITLE>D-Lib Magazine (January {year})</TITLE>'
             '<a href="01clips.html#pointers">Pointers in this Column</a>').encode()
       for key, year in hi.DLIB.items()},
    **{key: subject(key) for key in hi.SUBJECTS},
}


@pytest.mark.parametrize("key", hi.ROOTS)
def test_routes_can_be_ranked_without_assigning_year(key):
    data = PAGES[key]
    row, = feed.candidates(key, data if key in ("arsvi", "birzeit", "lwn", "ariadne") else data+data)
    url = row["url"]
    assert row["index"] == feed.INDEXES[key] and row["index_sha256"] == hashlib.sha256(data if key in ("arsvi", "birzeit", "lwn", "ariadne") else data+data).hexdigest()
    assert not hi.route(key, url+"?a") and not hi.route(key, url.replace("https:", "http:"))
    leaf = source_tree.classify(dict(contract=f"directory-{key}-v1", format="html", source_url=url,
                                    provider="registered", origin_family=key))
    assert leaf.series == hi.ROUTES[key][4] and leaf.year is None and potential.rating(leaf, {})[0] > 0
    if key in review.PARSERS:
        assert material_routes.identify(dict(url=url))[0] == "review_required"
        assert material_routes.identify(dict(url=row["index"]))[0] == "metadata_only"
    if key == "labour":
        assert row["years"] == [1996, 1997]


NOMINEES = (
    b'<title>2000 | The Webby Awards</title>\n'
    b'<li><a href="https://www.webbyawards.com/press/press-releases/'
    b'the-webby-awards-2000-reveal-nominees-for-the-best-web-sites-of-the-year/" class="load-inline">'
    b'The Webby Awards 2000 Reveal Nominees for the Best Web Sites of the Year</a></li>'
)


def test_nomination_lead_cannot_borrow_the_winner_review_or_an_annual_fact():
    raw = PAGES["webby00"]+NOMINEES
    winner, lead = feed.candidates("webby00", raw)
    assert [winner] == feed.candidates("webby00", raw, include_collections=False)
    assert lead["url"] == lead["href"] == issue_catalogs.WEBBY_NOMINEES
    assert lead["origin_family"] == "webbynominees" and lead["years"] == [2000]
    assert lead["index_sha256"] == hashlib.sha256(raw).hexdigest() and lead["position"] == [2, 4]
    assert lead["index"] == feed.INDEXES["webby00"] and lead["rank"] < winner["rank"]
    assert not hi.route("webby00", lead["url"]) and not review.identify(lead["url"])
    leaf = source_tree.classify(dict(contract="directory-webbynominees-v1", format="html",
                                     source_url=lead["url"], provider="webby", origin_family=lead["origin_family"]))
    assert leaf.series == "webby-awards" and leaf.role == "reference" and leaf.year is None
    assert not any(r.get("origin_family") for r in feed.candidates("webby98", PAGES["webby98"]+NOMINEES))


@pytest.mark.parametrize("before,after", [
    (b"2000 |", b"2001 |"), (b"-2000-reveal", b"-1998-reveal"), (b"Reveal Nominees", b"Reveal Winners"),
    (b"-year/", b"-year/#anchor"), (b"year/\"", b"year/?query\""), (b"<li>", b"<li hidden>"),
    (b"<a ", b'<a href="wrong" '), (b"</a>", b""), (b"www.webbyawards.com", b"other.example"),
    (b"<li>", b'<option value="other" selected>2000</option><li>'),
])
def test_webby_rejects_unbound_or_ambiguous_nomination_lists(before, after):
    assert before in NOMINEES
    winner, = feed.candidates("webby00", PAGES["webby00"]+NOMINEES.replace(before, after))
    assert hi.route("webby00", winner["url"])


def test_adminet_requires_same_row_year_month_and_exact_public_route():
    archive = PAGES["adminet"]
    row, = feed.candidates("adminet", archive)
    assert row["years"] == [1999] and row["url"] == "https://admi.net/new/new9901.html"
    for old, new in [(b"1999", b"1998"), (b"Jan", b"Feb"), (b"9901", b"9913"),
                     (b"9901", b"9900"), (b"new9901", b"https://elsewhere.invalid/new9901"),
                     (b"new9901.html", b"new9901.html?x"), (b"</th>", b"</th></tr><tr>"),
                     (b"<th>1999</th>", b'<a name="1999"></a>')]:
        assert not feed.candidates("adminet", archive.replace(old, new))
    for year in (1995, 2002):
        assert not feed.candidates("adminet", archive.replace(b"1999", str(year).encode())
                                   .replace(b"9901", f"{year % 100:02d}01".encode()))
    with pytest.raises(ValueError, match="AdmiNet"):
        feed.candidates("adminet", archive.replace(b"Archive", b"Home"))


def test_adminet_carrier_year_never_dates_unreviewed_address():
    issue = b'<title>AdmiNet - What\'s New  Archive Jan 1999</title><li><a href="http://test.example.org">Caf\xe9</a>'
    task = dict(schema=source_execution.SCHEMA, source_url="https://admi.net/new/new9901.html",
                source_id="adminet-test", origin_family="adminet", format="html", charset="iso-8859-1",
                input=dict(bytes=len(issue), sha256=hashlib.sha256(issue).hexdigest()))
    _, raw = source_execution.parse_bytes(task, issue)
    rows = [v["record"] for v in map(json.loads, raw.splitlines()) if v["record_type"] == "observation"]
    assert any(row["kind"] == "html_reference" for row in rows)
    assert all(row["observed_year"] is None and not row["year_evidence_for_target"] for row in rows)


def test_calendars_and_scope():
    for key, a, b in [("scoutss", b"0606", b"0607"), ("scoutss", b"0606", b"0230"),
                      ("stanford", b"stan01", b"stan00"), ("scoutbe", b"/be/", b"/se/"),
                      ("gazette", b"toc73", b"toc72"), ("nadigest", b"Monday", b"Sunday"),
                      ("labour", b"1996", b"1995")]:
        assert not feed.candidates(key, PAGES[key].replace(a, b))
    with pytest.raises(ValueError):
        feed.candidates("tldp", PAGES["tldp"].replace(b"1999", b"2000"))


def test_next_page_inherits_one_scout_budget(tmp_path, monkeypatch):
    hub = Frontier(tmp_path/"hub", data_kind="recorded", consumer_id="pc",
                   workers={"d": ["discovery"], "a": ["html"]},
                   providers={"scout": dict(hosts=["scout.wisc.edu"], interval_s=0, window_seconds=3600,
                                            requests=20, bytes=64*MIB)},
                   discovery=dict(node="d", low=2, high=6, providers={"scout": dict(requests_max=2, bytes_max=3*MIB)}),
                   publisher=dict(reserve_bytes=0, claimants=["a"]))
    box = Outbox(tmp_path/"box", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0)
    worker = Worker(box, hub, capabilities=["html"])
    assert worker.tick()["state"] == "waiting"
    worker.close()
    with pytest.raises(ValueError):
        feed.Feed(hub, tmp_path, providers={"scoutse2": "scout"})
    data = {k: PAGES[k] for k in hi.SUBJECTS}
    link = '<a href="/Reports/SciEng/archive?page=1">Next ›</a>'.encode()
    data["scoutse"] += link
    data["scoutse2"] = PAGES["scoutse"].replace(b"2001", b"1999")
    follow = set()
    feed.candidates("scoutse", data["scoutse"].replace(b"page=1", b"page=2"), next_pages=follow)
    assert not follow
    monkeypatch.setattr(feed.Index, "read", lambda self, acquire: data[self.key])
    skip = [feed.candidates(k, data[k])[0]["url"] for k in ("scoutse", "scoutbe")]
    owner = feed.Feed(hub, tmp_path, providers={k: "scout" for k in hi.SUBJECTS}, max_pending=2, exclude=skip)
    submitted = []
    original = hub.prepare

    def capture(source, **kwargs):
        submitted.append(source["source_semantics"])
        return original(source, **kwargs)

    monkeypatch.setattr(hub, "prepare", capture)
    with ThreadPoolExecutor(3) as pool:
        state = owner.once(pool)
    assert state["state"] == "exhausted"
    assert set(owner.indexes) == set(data)
    with database(hub.path) as db:
        tasks = [json.loads(row[0]) for row in db.execute("SELECT description FROM tasks")]
    assert len(tasks) == 2 and {t["origin_family"] for t in tasks} == {"scoutss", "scoutse"}
    assert any(feed.INDEXES["scoutse2"]+"#" in json.dumps(t) for t in submitted)
    extra = feed.Feed(hub, tmp_path, providers={"scoutbe": "scout"}, max_pending=2)
    with ThreadPoolExecutor(1) as pool:
        extra.tick(pool)
        wait(list(extra.futures.values()))
        assert extra.tick(pool)["created"]["scoutbe"] == 0


def test_only_one_verified_selector_per_native_row():
    body = issue(item())
    task = dict(schema=source_execution.SCHEMA, source_url=URL, source_id="fixture",
                origin_family="ncsa", contract="directory-ncsa-v1", format="html",
                input=dict(bytes=len(body), sha256=hashlib.sha256(body).hexdigest()))
    _, raw = source_execution.parse_bytes(task, body)
    rows = list(map(json.loads, raw.splitlines()))
    assert len(review.proposals(task, body, rows)) == 1
    assert not review.proposals(task, body, rows + rows)
    with pytest.raises(ValueError):
        review.proposals(task, body+b" ", rows)
    with pytest.raises(ValueError):
        review.proposals(dict(task, source_id="other"), body, rows)


def test_archive_children_require_exact_observed_edition_links():
    for k, body, expected in (
        ("webby", f'<option value="{feed.INDEXES["webby98"]}">1998</option>', "webby98"),
        ("dlibyear98", '<p class="archive"><span>February 1998 &#150; Volume 4 Issue 2</span>'
         ' [&nbsp;<a href="dlib/february98/02contents.html">Full Contents</a>&nbsp;]</p>', "dlib9802"),
    ):
        pages = set()
        assert not feed.candidates(k, body.encode(), next_pages=pages)
        assert pages == {expected}
        assert material_routes.identify({"url": feed.INDEXES[expected]})[0] == "metadata_only"
        for bad in (body.replace("1998", "2000", 1), body.replace('">', '?other">'),
                    body.replace(">1998<", ">2000<").replace("Volume 4", "Volume 6"), body.replace("https:", "http:").replace("Issue 2", "Issue 4")):
            pages.clear()
            feed.candidates(k, bad.encode(), next_pages=pages)
            assert not pages


def test_pointers_only_remove_exact_section_fragment():
    page = PAGES["dlib98"].replace(b"January", b"February").replace(b"01clips", b"02clips")
    row, = feed.candidates("dlib9802", page)
    assert row["url"].endswith("/february98/02clips.html") and row["href"] == "02clips.html#pointers"
    assert row["index"] == feed.INDEXES["dlib9802"]
    for bad in (b"02clips.html#news", b"03clips.html#pointers", b"02clips.html?out#pointers"):
        assert not feed.candidates("dlib9802", page.replace(b"02clips.html#pointers", bad))
    with pytest.raises(ValueError):
        feed.candidates("dlib0002", page)


@pytest.mark.parametrize("key", ["dlib0009", "dlib0010", "dlib0011", "dlib0012", "dlib01"])
def test_dlib_transition_keeps_exact_issue_and_section(key):
    family, number, month = hi.ISSUES[key]
    year = hi.DLIB[family]
    clips = f"{number:02d}clips.html"
    header = f"<title>D-Lib Magazine ({month} {year})</title>"
    link = f'<a href="{clips}">In Print</a>'
    body = (header+link+f'<a href="{clips}#points">Point to Point</a>').encode()
    row, = feed.candidates(key, body)
    assert row["url"] == feed.INDEXES[key].replace("contents.html", "clips.html")
    assert row["href"] == clips and row["title"] == "In Print" and row["years"] == [year]
    assert row["index_sha256"] == hashlib.sha256(body).hexdigest()
    assert material_routes.identify(dict(url=row["url"]))[0] == "review_required"
    for bad in (link.replace(clips, "02clips.html"), link.replace(clips, clips+"#pointers"),
                link.replace(clips, clips+"?x"), link.replace("In Print", "Pointers in this Column"),
                link.replace("In Print", "Point to Point"), link.replace("In Print", "In Print (PDF)")):
        assert not feed.candidates(key, (header+bad).encode())
    with pytest.raises(ValueError, match="wrong D-Lib issue"):
        feed.candidates(key, body.replace(month.encode(), b"February"))


def test_dlib_earlier_reports_keep_their_pointers_route_only():
    for key in ("dlib98", "dlib0002", "dlib0007", "dlib9912"):
        family, number, month = hi.ISSUES[key]
        header = f"<title>D-Lib Magazine ({month} {hi.DLIB[family]})</title>"
        clips = f"{number:02d}clips.html"
        url = feed.INDEXES[key].replace("contents.html", "clips.html")
        assert not feed.candidates(key, (header+f'<a href="{clips}">In Print</a>').encode())
        assert not hi.years(family, url, "In Print", "", None)
        old = header+f'<a href="{clips}#pointers">Pointers in this Column</a>'
        row, = feed.candidates(key, old.encode())
        assert row["url"] == url and row["href"] == clips+"#pointers"


def test_dlib_abbreviated_joint_title_requires_2001_combined_banner():
    header = '<title>D-Lib Magazine (July 2001)</title>'
    banner = '<img src="images/banner_jul-aug01.gif" alt="D-Lib Magazine">'
    link = '<a href="07clips.html">In Print</a>'
    page = header+banner+link
    row, = feed.candidates("dlib0107", page.encode())
    assert row["url"].endswith("/july01/07clips.html") and row["years"] == [2001]
    assert not feed.candidates("dlib0107", page.replace("07clips", "08clips").encode())
    for bad in (page.replace("July", "August"), page.replace("jul-aug01", "jul-aug00"),
                page.replace(banner, ""), page.replace(banner, banner+banner),
                page.replace(banner, f"<!--{banner}-->"), page.replace("<img", "<img hidden")):
        with pytest.raises(ValueError, match="wrong D-Lib issue"):
            feed.candidates("dlib0107", bad.encode())
    with pytest.raises(ValueError, match="wrong D-Lib issue"):
        feed.candidates("dlib0007", page.replace("2001", "2000").encode())


def _online(root, key, ceiling=3):
    from urllib.parse import urlsplit

    hub = Frontier(root/"hub", data_kind="recorded", consumer_id="pc",
                   workers={"d": ["discovery"], "a": ["html"]},
                   providers={"site": dict(hosts=[urlsplit(feed.INDEXES[key]).hostname], interval_s=0,
                                            window_seconds=3600, requests=20, bytes=64*MIB)},
                   discovery=dict(node="d", low=2, high=6, providers={"site": dict(requests_max=ceiling, bytes_max=3*MIB)}),
                   publisher=dict(reserve_bytes=0, claimants=["a"]))
    box = Outbox(root/"box", "a", "recorded", soft=128*MIB, hard=256*MIB, reserve=0)
    worker = Worker(box, hub, capabilities=["html"])
    assert worker.tick()["state"] == "waiting"
    worker.close()
    return hub


def test_robot_redirect_budget_includes_index_and_original(tmp_path, monkeypatch):
    from d140_support import responses
    rules = [(301, {"Location": "/home/robots.txt"}, b""), (200, {}, b"User-agent: *\nAllow: /\n")]
    hub = _online(tmp_path, "botany")
    idx = feed.Index(hub, tmp_path, "botany", "site",
                     opener=responses(*rules, *rules, (200, {}, PAGES["botany"])))
    with monkeypatch.context() as old:
        old.setattr(feed, "index_requests", lambda key: 2)
        with pytest.raises(ValueError, match="request_grant_exhausted"):
            idx.read(acquire=True)
        with pytest.raises(ValueError, match="request_grant_exhausted"):
            idx.read(acquire=True)
    with pytest.raises(ValueError, match="request_grant_exhausted"):
        idx.read(acquire=False)
    assert idx.read(acquire=True) == PAGES["botany"]
    assert idx.read(acquire=True) == PAGES["botany"]
    with database(hub.path) as db:
        assert db.execute("select requests from providers").fetchone()[0] == 5
    candidate, = feed.candidates("botany", PAGES["botany"])
    assert feed.prepare(hub, "botany", "site", candidate)[5] == 3
    assert len(list(idx.state.glob("review-*.json"))) == 1


def test_robot_ceiling_before_claim_and_no_cross_host(tmp_path):
    from d140_support import responses
    hub = _online(tmp_path/"small", "botany", ceiling=2)
    idx = feed.Index(hub, tmp_path/"small", "botany", "site", opener=responses())
    with pytest.raises(ValueError, match="budget directory"):
        idx.read(acquire=True)
    assert not idx.journal.exists()
    hub = _online(tmp_path/"full", "botany")
    idx = feed.Index(hub, tmp_path/"full", "botany", "site",
                     opener=responses((301, {"Location": "https://other.example.org/robots.txt"}, b"")))
    for _ in range(2):
        with pytest.raises(ValueError, match="invalid_robots_redirect"):
            idx.read(acquire=True)


def test_catalog_shared_provider_cooldown_does_not_hide_snapshots(tmp_path, monkeypatch):
    hub = _online(tmp_path, "dlibyear98")
    owner = feed.Feed(hub, tmp_path, providers={"dlibyear98": "site", "dlibyear00": "site"}, acquire=True)
    calls = []

    def read(idx, acquire):
        calls.append(idx.key)
        idx.wait = 30
        idx.wait_reason = "cooldown"
        return None

    monkeypatch.setattr(feed.Index, "read", read)
    with ThreadPoolExecutor(1) as pool:
        owner.once(pool)
        assert calls == ["dlibyear98"]
        owner.indexes["dlibyear00"].snapshot.touch()
        owner.once(pool)
        assert calls == ["dlibyear98", "dlibyear00"]
