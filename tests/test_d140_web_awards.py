"""Offline review-index fixtures. A guide's year is never a date for its linked sites."""
import hashlib
from urllib.parse import urljoin

import pytest

from creeperman.d140.web_awards import ROOTS, category, parse

DATABASE = "<title>On the Net in DATABASE: A Column by Greg R. Notess</title>"
WANDER = "<title>Web Wanderings: A Column in EContent by Greg R. Notess</title>"
ONLINE = """<title>On the Net: A Column by Greg R. Notess Sunday, Dec 27 2026 at 10:35</title>
<h1>"On the Net" in <i>Online</i></h1>"""
COLUMN = '<a href="archive/9906.html">News sources</a>. 22(3): 57-60, June-July 1999.'
MUSE = """<title>MW98: BEST OF THE WEB</title>
<h3>A juried competition, coordinated by our judges, chose the "Best of the Web" in 1998.</h3>"""
MUSE99 = MUSE.replace("1998", "1999").replace("MW98: BEST OF THE WEB",
                                             "Archives &amp; Museum Informatics: MW99 - Best of the Web")
AWARD = """<table><h3>The Categories</h3>
<h4><a href="virtual.html">Virtual Exhibition</a><br>
<a href="win_virtual.html"><em>and the winner is...</em></a></h4>
<h4>Best Overall Site<br> <a href="win_overall.html">and the winner is...</a></h4></table>"""
NEXT = """<h3>[See <a href="http://www.archimuse.com/mw99/best/index.html">"Best of the Web 1999"</a>]</h3>"""
GWB = "<title>Global Web Builders Australian Cyber Station</title><h1>Global Web Builders Australian Cyber Station</h1>"


def test_database_uses_adjacent_citation_and_ignores_wrong_duplicate():
    url = ROOTS["notess"]
    menu = """<ul><li><a href="onthenet.shtml">On the Net in Online</a></li>
<li><a href="webwander.shtml">Web Wanderings in EContent</a></li>
<li><a href="https://other.example/webwander.shtml">Web Wanderings in EContent</a></li></ul>"""
    wrong = COLUMN.replace("22(3)", "21(3)").replace("1999", "1998")
    issue = '<a href="archive/9802a.html">Another column</a>. 21(1):32-37, Feb.-Mar. 1998.'
    raw = f"{DATABASE} ©{menu}{menu}<table><tr><td>{wrong}<br>\n{COLUMN}<br>{COLUMN}<br>{issue}</td></tr></table>"
    body = raw.encode("latin1")
    children, (news, other) = parse("notess", url, body)
    assert children == [urljoin(url, "onthenet.shtml"), urljoin(url, "webwander.shtml")]
    assert news == dict(url=urljoin(url, "archive/9906.html"), href="archive/9906.html", index=url,
                        index_sha256=hashlib.sha256(body).hexdigest(), position=[6, 0], year=1999,
                        title="News sources", period="1999-06", rank=2)
    assert other["period"] == "1998-02"
    assert category("notess", news["url"]) == ("resources", "us")


@pytest.mark.parametrize("wrong", [
    COLUMN.replace("1999", "1998"), COLUMN.replace("22(3)", "20(3)"), COLUMN.replace("22(3)", "22(4)"),
    COLUMN.replace("June-July", "April-May"), COLUMN.replace("9906", "9906a"), COLUMN.replace("</a>", ""),
    COLUMN.replace(". 22", "<br>. 22"), COLUMN.replace("archive/", "//example.org/archive/"),
    COLUMN.replace("archive/", "http://notess.com/write/https://notess.com/write/archive/"),
    COLUMN.replace("href", "onclick='x' href"), COLUMN.replace("9906", "9506").replace("1999", "1995"),
    f"<nav>{COLUMN}</nav>", f"<span hidden>{COLUMN}</span>",
])
def test_notess_no_cross_row_or_unverified_articles(wrong):
    raw = f"{DATABASE}<table><tr><td>{wrong}</td></tr></table>".encode()
    assert parse("notess", ROOTS["notess"], raw) == ([], [])


def test_notess_columns_have_different_volume_calendars():
    url = ROOTS["notess"]
    body = f"""{ONLINE}<ul><li><a href="http://notess.com/write/archive/9903.shtml">Alerts</a>.
23(2):75-78, March-April 1999.</li><li>{COLUMN}</li></ul>"""
    children, (row,) = parse("notess", urljoin(url, "onthenet.shtml"), body.encode())
    assert not children
    assert row["href"] == "http://notess.com/write/archive/9903.shtml"
    assert row["url"] == "https://notess.com/write/archive/9903.shtml" and row["year"] == 1999
    special = '<a href="archive/200002ww.html">Software reviews</a>. 23(1): 64-67, Feb.-Mar. 2000'
    body = f"{WANDER}<table><tr><td>{COLUMN}<br>{special}</td></tr></table>"
    _, (row,) = parse("notess", urljoin(url, "webwander.shtml"), body.encode())
    assert row["period"] == "2000-02"


def test_museum_nominees_and_matched_winners_precede_navigation():
    nominees = '<h3>Nominations Received</h3><blockquote><a href="nomin.html">assembled list</a></blockquote>'
    url = ROOTS["muse"]
    body = MUSE + NEXT + AWARD + nominees + '<a href="committee.html">The jury</a>'
    children, items = parse("muse", url, body.encode())
    assert children == ["https://www.archimuse.com/mw99/best/index.html"]
    assert [r["href"] for r in items] == ["nomin.html", "virtual.html", "win_virtual.html", "win_overall.html"]
    assert all(r["year"] == 1998 and category("muse", r["url"]) for r in items)
    assert category("muse", items[2]["url"]) == ("winners", "us")
    assert items[0]["rank"] > items[2]["rank"]
    bad = body.replace("win_virtual.html", "win_research.html").replace("www.archimuse.com", "attacker.org")
    children, items = parse("muse", url, bad.encode())
    assert not children and "win_research.html" not in {r["href"] for r in items}


def test_museum_prior_edition_keeps_literal_fragment_but_downloads_once():
    previous = """<h4>Previous Best of the Web contest results:</h4>
<a href="../../mw97/mw97best.htm#best">Museums and the Web 1997</a>"""
    body = MUSE99 + AWARD.replace("Virtual Exhibition", "Online Exhibition") + previous * 2
    children, items = parse("muse", "https://www.archimuse.com/mw99/best/index.html", body.encode())
    assert not children and len(items) == 4
    old, = [r for r in items if r["year"] == 1997]
    assert old["href"].endswith("#best") and old["url"] == "https://www.archimuse.com/mw97/mw97best.htm"


def test_gwb_only_observed_dated_shortlists():
    guide = GWB + """<a href="hero/heros.html"><b>Global heroes</b></a>
<a href="http://www.gwb.com.au/gwb/dlg.html">Australian Definitive Lifestyle Guide</a>
<a href="hall/hall.html">Hall of fame</a><a href="hero/hero97.html">Global Heroes in 1997</a>"""
    children, items = parse("gwb", ROOTS["gwb"], guide.encode())
    assert not items and children == ["https://gwb.com.au/gwb/hero/heros.html"]
    body = b"""<title>Global Heroes</title><h3><a href="hero95.html">Global Heroes in 1995</a>
<a href="hero96.html">Global Heroes in 1996</a><a href="hero97.html">Global Heroes in 1996</a>
<a href="hero97.html?redirect">Global Heroes in 1997</a></h3>"""
    more, (row,) = parse("gwb", children[0], body)
    assert not more and row["year"] == 1996 and category("gwb", row["url"]) == ("directory", "au")


@pytest.mark.parametrize("name,body", [
    ("muse", MUSE.replace("1998", "1999")), ("notess", WANDER),
    ("notess", DATABASE + '<base href="https://elsewhere.invalid/">'), ("gwb", "<title>Global Heroes</title>"),
])
def test_wrong_page_or_origin_rejected(name, body):
    with pytest.raises(ValueError):
        parse(name, ROOTS[name], body.encode())
    with pytest.raises(ValueError):
        parse(name, ROOTS[name] + "?page=2", body.encode())
    assert category(name, ROOTS[name]) is None
