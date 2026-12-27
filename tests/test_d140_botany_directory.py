"""The calendar anchor alone identifies the subject of a monthly botanical review."""
import hashlib
import json

import pytest

from creeperman import source_execution, source_review
from creeperman.d140 import botany_directory as bot

URL = bot.ROOT + "jul98.shtml"
TITLE = "Scott's Botanical Links--July 1998"
ADDRESS = "http://Garden.Example.org/flora?one=1&amp;two=2"
STAMP = "July 9, 1998"


def item(stamp=STAMP, href=ADDRESS, name="Plants &amp; Gardens"):
    return (f'<dt><a href="{href}">{stamp}</a> - {name}\n'
            '<dd>A collection of rare species. See <a href="http://other.example.org/">related sites</a>. '
            '(***1/2) SR\n')


def issue(items, title=TITLE, heading=TITLE):
    return (f'<title>{title}</title>\n<h1>{heading}</h1>\n'
            '<a href="http://home.example.org/">Home page</a>\n'
            f'Past links:\n<dl>\n{items}</dl>\n').encode()


def test_daily_link_binds_only_native_undated_subject():
    body = issue(item())
    row, = bot.entries(URL, body)
    task = dict(schema=source_execution.SCHEMA, source_url=URL, source_id="botany-test",
                origin_family="botany", format="html",
                input=dict(bytes=len(body), sha256=hashlib.sha256(body).hexdigest()))
    _, data = source_execution.parse_bytes(task, body)
    observations = [r["record"] for r in map(json.loads, data.splitlines()) if r["record_type"] == "observation"]
    assert all(not o["year_evidence_for_target"] and o["observed_year"] is None for o in observations)
    selectors = [source_review.directory_entry_selector(o) for o in observations if o["kind"] == "html_reference"]
    assert selectors.count(row["selector"]) == 1
    assert row["selector"]["hostname"] == "garden.example.org" and row["year"] == 1998
    assert row["selector"]["reference"] == ADDRESS.replace("&amp;", "&")
    witness = row["witness"]
    assert witness["listing"] == "Plants & Gardens" and witness["edition"] == "1998-07-09"
    assert witness["input_sha256"] == task["input"]["sha256"] and witness["source_url"] == URL
    assert STAMP in witness["date_basis"] and witness["recipe"] == bot.RECIPE


@pytest.mark.parametrize("url", [
    URL.replace("www.", ""), URL.replace("www.ou.edu", "example.org"), URL.replace("https:", "http:"),
    URL+"?download", URL+"#day", URL.replace("jul98", "jul02"), URL.replace("jul98", "xxx98"),
    URL.replace("jul98", "jul00"), URL.replace("jul98", "jun98"),
])
def test_wrong_scope(url):
    assert not bot.entries(url, issue(item()))


@pytest.mark.parametrize("stamp", [
    "", "1998", "July 32, 1998", "July 0, 1998", "June 9, 1998", "July 9, 2000", "July 9, 1998 revised",
])
def test_date_is_not_inherited(stamp):
    body = issue(item(stamp=stamp) + item(stamp="July 8, 1998"))
    assert [r["witness"]["edition"] for r in bot.entries(URL, body)] == ["1998-07-08"]


@pytest.mark.parametrize("markup", [
    item(href="http://127.0.0.1/"), item(href="ftp://example.org/"), item(href="/menu"),
    item(href="http://@example.org/"), item(href="http://name@example.org/"), item(href=""),
    item(href="http://bad host.example.org/"), item(href=bot.ROOT+"jun98.shtml"),
    item(name="404 Not Found"), item(name=""), item().replace("href=", "hidden href="),
    item().replace("href=", 'href="http://example.org/" href='), "<nav>"+item()+"</nav>",
    item()+item(href="http://conflicting.example.org/"), item().replace("(***1/2)", ""),
])
def test_reject_ambiguous_or_nonreview(markup):
    assert not bot.entries(URL, issue(markup))


def test_titles_and_headings_must_agree():
    assert not bot.entries(URL, issue(item(), title="Not found"))
    assert not bot.entries(URL, issue(item(), heading="Scott's Botanical Links--July 1999"))


def test_leap_year_and_latin1():
    title = "Scott's Botanical Links--February 2000"
    url = bot.ROOT + "feb00.shtml"
    raw = issue(item("February 29, 2000", name="Éditions"), title, title).decode().encode("latin1")
    [entry] = bot.entries(url, raw)
    assert entry["witness"]["listing"] == "Éditions"
    assert entry["witness"]["input_sha256"] == hashlib.sha256(raw).hexdigest()
    assert entry["witness"]["edition"] == "2000-02-29"
    assert not bot.entries(url.replace("00.", "99."), raw.replace(b"2000", b"1999"))
