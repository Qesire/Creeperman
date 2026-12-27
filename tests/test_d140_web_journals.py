"""Check each visible archive label against its own linked issue."""
import hashlib

import pytest

from creeperman.d140 import web_journals as journals

LEGAL = journals.ROOTS["legaline"]
COVER = journals.ROOTS["coverxml"]
LAW_TITLE = "<title>Law Office of Robert J. Ambrogi &gt; Articles</title>"
LAW_HEAD = '<div align="Center"><b>1998</b></div>'
LAW_LINK = "http://www.legaline.com/col40.html"
LAW_ROW = f'<li>June 1998: <a href="{LAW_LINK}">Readers’ Web Sites</a> .</li>'
LAW = LAW_TITLE+LAW_HEAD+"\n"+LAW_ROW
XML_TITLE = "<title>Cover Pages: Cover Pages News Channels</title>"
PRESS = ('<li>XML Industry News <a href="http://xml.coverpages.org/xmlnews1999H1.html">'
         'January - June 1999</a>.</li>')


def test_legal_review_retains_the_literal_href_and_binds_the_month_and_section():
    article = '<div align="Center"><b>2000</b></div><li>May: <a href="mayonline.htm">Law</a></li>'
    raw = (LAW_TITLE + article + LAW_HEAD + "\n" + LAW_ROW*2).encode()
    children, rows = journals.parse("legaline", LEGAL, raw)
    assert not children and len(rows) == 2
    assert rows[0] == dict(index=LEGAL, index_sha256=hashlib.sha256(raw).hexdigest(), href=LAW_LINK,
                           url="https://www.legaline.com/col40.html", position=[2, LAW_ROW.index("<a")],
                           title="Readers’ Web Sites", years=[1998], published="1998-06", rank=3, year=1998)
    assert rows[1]["published"] == "2000-05" and rows[1]["rank"] == 2
    assert all(journals.category("legaline", r["url"]) == ("legal-online", "us") for r in rows)
    assert journals.category("legaline", LEGAL) is None


@pytest.mark.parametrize("bad", [
    LAW.replace("June", "July"), LAW.replace(LAW_HEAD, ""), LAW.replace("1998", "1997", 1),
    LAW.replace("June 1998", "June 1999"), LAW.replace("col40", "col41"), LAW.replace("</li>", ""),
    LAW.replace("<a ", "<a hidden "), LAW.replace("</a>", ""), LAW.replace("<a ", "<a onclick='x()' "),
    LAW.replace(LAW_LINK, "/C:/My%20Documents/legaline/col40.html"),
    LAW.replace(LAW_LINK, LAW_LINK + "?page=1"), LAW.replace("legaline.com", "legaline.com.example"),
    LAW.replace(LAW_LINK, "http://www.legaline.com/https://www.legaline.com/col40.html"),
    LAW+LAW_ROW.replace("Readers", "Publishers"),
])
def test_no_reconstructed_issue_or_ambiguous_review(bad):
    assert journals.parse("legaline", LEGAL, bad.encode()) == ([], [])


def test_xml_edition_ranges_and_legacy_industry_links_remain_dated_at_native_precision():
    raw = (XML_TITLE + '<li><a href="sgmlnew96.html">SGML/XML News for 1996</a></li>'
           '<li><a href="news1999Q2.html">SGML and XML News. April - June, 1999</a></li>'
           '<li><a href="xmlPapers1997.html">XML Articles and Papers 1996 - 1997</a></li>'
           '<li><a href="xmlPapers1999H2.html">XML Articles and Papers July-December, 1999</a></li>'
           '<li><a href="xmlPapers2000Q4.html">XML Articles and Papers October - December, 2000</a></li>'
           + PRESS + PRESS).encode()
    children, rows = journals.parse("coverxml", COVER, raw)
    assert not children and [r["published"] for r in rows] == [
        "1996", "1999-04/1999-06", "1999-01/1999-06", "1996/1997", "1999-07/1999-12", "2000-10/2000-12"]
    assert rows[2]["href"] == "http://xml.coverpages.org/xmlnews1999H1.html"
    assert rows[2]["url"] == "https://xml.coverpages.org/xmlnews1999H1.html"
    assert rows[3]["years"] == [1996, 1997] and "year" not in rows[3]
    assert all(journals.category("coverxml", r["url"]) == ("cover-pages", "global") for r in rows)
    assert journals.category("coverxml", COVER) is None


@pytest.mark.parametrize("bad", [
    PRESS.replace("XML Industry News ", ""), PRESS.replace("January", "July"), PRESS.replace("1999", "2000"),
    PRESS.replace("1999", "2001", 1), PRESS.replace("H1", "H2"), PRESS.replace("H1", "Q1"),
    PRESS.replace("</li>", ""), PRESS.replace("<a ", "<a ping='send' "),
    PRESS.replace("xml.coverpages.org", "xml.coverpages.org.other"), PRESS.replace(".html", ".html#announcement"),
    '<li><a href="news2002Q1.html">SGML/XML News January - March 2002</a></li>',
    '<li><a href="xmlPapers1997.html">XML Articles and Papers 1997</a></li>',
])
def test_wrong_xml_series_year_or_period_are_unusable(bad):
    assert journals.parse("coverxml", COVER, (XML_TITLE+bad).encode()) == ([], [])


@pytest.mark.parametrize("name,body", [("legaline", LAW), ("coverxml", XML_TITLE+PRESS)])
def test_requires_a_unique_authentic_index_identity(name, body):
    url = journals.ROOTS[name]
    for location, text in [(url+"?q", body), (url, body+body), (url, '<base href="https://elsewhere/">'+body)]:
        with pytest.raises(ValueError):
            journals.parse(name, location, text.encode())


@pytest.mark.parametrize("name,body", [("legaline", LAW), ("coverxml", XML_TITLE+PRESS)])
def test_dated_web_journal_route_stays_a_reference(tmp_path, name, body):
    pytest.importorskip("zstandard")
    from creeperman.d140 import directory_feed, source_tree
    from test_d140_feed_fairness import _specialist

    hub = _specialist(tmp_path, name)
    _, rows = journals.parse(name, directory_feed.INDEXES[name], body.encode())
    task = directory_feed.prepare(hub, name, name, rows[0])[0]
    assert source_tree.classify(task).role == "reference"
