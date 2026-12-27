"""Historic issue metadata identifies the carrier, never the target year."""
import hashlib
import json

import pytest

pytest.importorskip("zstandard")

from creeperman import source_execution
from creeperman.d140 import directory_feed as feed, period_archive as archive


TITLE = (b'<title>Articles - Ariadne</title><meta name="citation_issn" content="1361-3200">'
         b'<h1>Articles</h1>')
GROUP = (b'<h2>Issue 1</h2><ul class="toc"><li><h2><a href="/issue/1/elib">'
         b'eLib Starts to Deliver</a></h2></li></ul>')


@pytest.mark.parametrize("start,last,year", [
    (1, 6, 1996), (7, 12, 1997), (13, 18, 1998), (19, 22, 1999), (23, 25, 2000), (26, 29, 2001)
])
def test_issue_groups(start, last, year):
    for number in range(start, last+1):
        url = f"https://ariadne.ac.uk/issue/{number}/web-editor"
        assert archive.years(url, "Ariadne article") == archive.years(url+"/", "Article") == (year,)


def test_literal_articles_only():
    page = TITLE + GROUP.replace(b"</ul>", b'<li><h2><a href="/issue/1/unlisted.html">Other</a></h2></li></ul>')
    row, = feed.candidates("ariadne", page)
    assert (row["href"], row["url"]) == ("/issue/1/elib", "https://ariadne.ac.uk/issue/1/elib")
    assert row["years"] == [1996] and row["title"] == "eLib Starts to Deliver"
    assert row["index"] == archive.ROOT and row["index_sha256"] == hashlib.sha256(page).hexdigest()
    assert not archive.years(row["url"], "  ")
    for old, new in (("1/", "0/"), ("1/", "30/"), ("1/", "01/"), ("elib", "elib?x"),
                     ("elib", "elib#top"), ("elib", "ELIB"), ("elib", "elib/index.html"),
                     ("elib", "../archive"), ("https:", "http:"), ("ariadne.ac.uk", "example.org")):
        assert not archive.years(row["url"].replace(old, new), row["title"])


@pytest.mark.parametrize("old,new", [
    (b"1361-3200", b"0102-1234"), (b"Issue 1", b"Issue 2"), (b"Articles -", b"Authors -"),
    (b'<ul class="toc">', b'<ul class="nav">'), (b"/issue/1/", b"/foo/../issue/1/"),
    (b"/issue/1/", b"http://ariadne.ac.uk/issue/1/"),
])
def test_wrong_journal_and_cross_issue_links_fail_closed(old, new):
    with pytest.raises(ValueError, match="Ariadne"):
        feed.candidates("ariadne", (TITLE + GROUP).replace(old, new))


def test_article_year_not_exported_for_ordinary_references():
    body = (b'<meta name="citation_publication_date" content="1996">'
            b'<a href="http://library.example.org/">Example</a>')
    task = dict(schema=source_execution.SCHEMA, source_url="https://ariadne.ac.uk/issue/1/elib",
                source_id="ariadne-test", origin_family="ariadne", format="html",
                input=dict(bytes=len(body), sha256=hashlib.sha256(body).hexdigest()))
    _, data = source_execution.parse_bytes(task, body)
    links = [r["record"] for r in map(json.loads, data.splitlines()) if r["record_type"] == "observation"]
    assert links and all(not r["year_evidence_for_target"] and r["observed_year"] is None for r in links)


@pytest.mark.parametrize("location", ["/issue/1/elib/", "/issue/1/bubl/", "/issue/2/elib/", "/issue/1/elib/?x"])
def test_one_same_article_directory_redirect(location):
    import io

    from d140_support import responses
    from creeperman.d140.acquire import Acquisition, Stop

    url = "https://ariadne.ac.uk/issue/1/elib"
    grant = dict(source_url=url, requests_max=3, bytes_max=4096, interval_s=0, expires_at=60)
    cost = dict(requests=0, bytes=0, unknown=False)
    get = responses((404, {}, b""), (301, {"Location": location}, b""), (200, {}, b"article"))
    tx = Acquisition(dict(grant=grant, contract="directory-ariadne-v1"), cost, lambda c: None,
                     agent="test", timeout=1, clock=lambda: 0, opener=get)
    target = io.BytesIO()
    if location == "/issue/1/elib/":
        assert tx.read(url, target, 4096)[0] == url+"/"
        assert cost["requests"] == 3 and target.getvalue() == b"article"
    else:
        with pytest.raises(Stop) as exc:
            tx.read(url, target, 4096)
        assert exc.value.reason == "redirect_outside_issue" and cost["requests"] == 2
