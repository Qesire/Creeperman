"""Check calendar witnesses independently of the daily reviews inside each issue."""
import hashlib

import pytest

from creeperman.d140 import daily_sites as daily

ROOT = daily.ROOTS["danweb"]
OPEN = ("<TITLE>Dan Pollock's Site Of The Day</TITLE>\n"
        '<DIV ID="top" CLASS="MENU"><DIV CLASS="MENUBODY"><B>siteoftheday</B><BR>\n')
YEAR = "&nbsp;-- 2001\n --<BR>\n"
LINK = '&nbsp;&nbsp;<A CLASS="MENU" HREF="/siteoftheday/2001/december/">december</A><BR>\n'
CLOSE = "</DIV></DIV><H1>site of the day</H1>"


def test_month_under_a_printed_year_has_an_exact_source_witness():
    body = (OPEN+YEAR+LINK*2+LINK.replace("december", "january")
            +(YEAR+LINK).replace("2001", "2000")+CLOSE+LINK).encode()
    children, rows = daily.parse("danweb", ROOT, body)
    assert not children and [r["published"] for r in rows] == ["2001-12", "2001-01", "2000-12"]
    assert rows[0] == dict(index=ROOT, index_sha256=hashlib.sha256(body).hexdigest(), position=[5, 12],
                           href="/siteoftheday/2001/december/", url=ROOT+"2001/december/", title="december",
                           year=2001, published="2001-12", rank=3)
    assert all(daily.category("danweb", r["url"]) == ("site-of-the-day", "global") for r in rows)
    assert not daily.category("danweb", ROOT)
    assert not daily.category("other", rows[0]["url"])


@pytest.mark.parametrize("row", [
    LINK, YEAR+LINK.replace("2001", "2000"), YEAR+LINK.replace("december", "july", 1),
    YEAR+LINK.replace("december", "ferbruary"), YEAR+LINK.replace("/site", "//other.org/site"),
    YEAR+LINK.replace("/site", "/../site"), YEAR+LINK.replace('r/"', 'r/?a"'),
    YEAR+LINK.replace("HREF", "onclick='go()' HREF"),
    YEAR+LINK.replace("HREF", "hidden HREF"), YEAR+LINK.replace("MENU", "POST"),
    YEAR+YEAR.replace("2001", "unknown")+LINK,
    (YEAR+LINK).replace("2001", "1995"), (YEAR+LINK).replace("2001", "2002"),
])
def test_no_unwitnessed_month_or_assumed_year(row):
    assert daily.parse("danweb", ROOT, (OPEN+row+CLOSE).encode()) == ([], [])


@pytest.mark.parametrize("url", [
    ROOT+"2002/december/", ROOT+"2001/misspelled/", ROOT+"2001/may/?x",
    ROOT.replace(".org/", ".org.example/")+"2001/may/", ROOT+"2001/May/",
])
def test_source_tree_requires_the_exact_publisher_and_period(url):
    assert not daily.category("danweb", url)


@pytest.mark.parametrize("old,new", [
    ("Dan Pollock", "Other"), ("<TITLE>", "<base href='/else/'><TITLE>"),
    ("MENUBODY", "BODY"), ("</A>", ""), ("</DIV></DIV>", "</DIV>"), ("<H1>", "<H1>other "),
])
def test_archive_identity_and_template(old, new):
    with pytest.raises(ValueError):
        daily.parse("danweb", ROOT, (OPEN+YEAR+LINK+CLOSE).replace(old, new).encode())


def test_calendar_feeds_reference_tasks_only(tmp_path):
    pytest.importorskip("zstandard")
    from creeperman.d140 import directory_feed, source_tree
    from test_d140_feed_fairness import _specialist

    hub = _specialist(tmp_path, "danweb")
    _, rows = daily.parse("danweb", directory_feed.INDEXES["danweb"], (OPEN+YEAR+LINK+CLOSE).encode())
    task = directory_feed.prepare(hub, "danweb", "danweb", rows[0])[0]
    assert source_tree.classify(task).role == "reference"
